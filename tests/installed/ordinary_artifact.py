"""Verify ordinary bytes values on the engine against an installed SQLite preview wheel.

Bytes are ordinary values: the default codec carries them, inline up to the
engine's inline limit and as one local content-addressed store object above
it. A rerun binds the producer's exact retained bytes only when they verify
against the store; missing, corrupt or unreachable bytes refuse the rerun
before it writes. `DAG`, `PAYLOAD`, `SCALARS` and `check_original` keep the
old route's bounded-artifact contract for `ordinary_artifact_restore`.
"""

import argparse
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import NO_VALUE, ROOT, check_report, command, db_snapshot, require
from ordinary_rerun import (
    EngineStore, check_decision, check_effects, check_engine_run, check_linked_facts, install,
)

PAYLOAD = bytes(range(256)) * 8  # All octet values, at the exact 2048-byte limit.

DAG = """\
from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("a", encoding="utf-8") as marker:
        marker.write(name + "\\n")


@task
def producer():
    record("producer")
    return Path("producer-input").read_bytes()


@task
def flag():
    return False


@task
def nothing():
    return None


@task(inputs={"data": "producer", "flag_value": "flag", "empty_value": "nothing"})
def consumer(data, flag_value, empty_value):
    record("consumer")
    if type(data) is not bytes or data != bytes(range(256)) * 8:
        raise ValueError("consumer did not receive the exact bytes")
    if flag_value is not False or empty_value is not None:
        raise ValueError("consumer did not receive the exact scalars")
    record("verified")
    if not Path("ready").exists():
        raise ValueError("fixture failure before the external marker")
    return len(data)
"""

SDK = """\
import json
import sys

from flow_sdk.local import LocalCommandError, LocalRunIncomplete, inspect, rerun, run

verb, *args = sys.argv[1:]
try:
    if verb == "inspect":
        report = inspect(args[0])
    elif verb == "run":
        source, db, root = args
        report = run(source, db, workers=2, artifact_root=root)
    elif verb == "rerun":
        source, parent, db, root = args
        report = rerun(source, parent, ["consumer"], db, artifact_root=root)
    else:
        assert verb == "postgres"
        source, root = args
        try:
            run(source, postgres=True, artifact_root=root)
        except LocalCommandError:
            sys.exit(2)
        raise AssertionError("PostgreSQL ran without an endpoint")
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(1)
print(json.dumps(report))
"""

SCALARS = {"flag": ("succeeded", False), "nothing": ("succeeded", None)}


def check_original(report):
    # Reuse the strict scalar/status checks on the rest of the report.
    tasks = report["tasks"].copy()
    row = tasks.pop("producer")
    require(
        row.keys() - {"worker"} == {"status", "artifact"}
        and row["status"] == "succeeded"
        and ("worker" not in row or isinstance(row["worker"], str)),
        "producer must report a succeeded artifact, not an inline value",
    )
    ref = row["artifact"]
    digest = hashlib.sha256(PAYLOAD).hexdigest()
    workspace = ref["workspace_id"]
    require(
        isinstance(workspace, str)
        and re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace)
        and ref
        == {
            "format": "artifact-ref-v1",
            "backend": "local",
            "workspace_id": workspace,
            "blob_digest": f"sha256:{digest}",
            "byte_count": str(len(PAYLOAD)),
        },
        f"invalid local ArtifactRef: {ref!r}",
    )
    check_report(
        json.dumps({**report, "tasks": tasks}),
        {**SCALARS, "consumer": ("failed", NO_VALUE)},
    )
    return Path(workspace) / f"blob-{digest}"


# Above the engine's 16 KiB inline limit: one store object.
ENGINE_PAYLOAD = bytes(range(256)) * 80
ENGINE_DAG = DAG.replace("bytes(range(256)) * 8", "bytes(range(256)) * 80")

ENGINE_SDK = """\
import json
import sys

from flow_sdk.local import LocalCommandError, LocalRunIncomplete, inspect_run, rerun, run

verb, *args = sys.argv[1:]
try:
    if verb == "inspect":
        report = inspect_run(args[1], args[0])
    elif verb == "run":
        source, db, root = args
        report = run(source, db, workers=2, artifact_root=root, run_id="parent")
    elif verb == "rerun":
        source, db, root, run_id = args
        report = rerun(source, tasks=["consumer"], db=db, artifact_root=root,
                       parent="parent", run_id=run_id)
    else:
        assert verb == "postgres"
        source, root = args
        try:
            run(source, postgres=True, artifact_root=root)
        except LocalCommandError:
            sys.exit(2)
        raise AssertionError("PostgreSQL ran without an endpoint")
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(1)
except LocalCommandError as exc:
    print(exc, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
"""

ENGINE_SCALARS = {"flag": ("succeeded", False), "nothing": ("succeeded", None)}


def check_engine_original(report, cas):
    """The producer's bytes are one verified local store object; the
    consumer failed after receiving the exact bytes."""
    check_engine_run(report, {
        **ENGINE_SCALARS, "producer": ("succeeded", NO_VALUE), "consumer": ("failed", NO_VALUE),
    })
    require(report["tasks"]["consumer"]["failure_message"]
            == "ValueError: fixture failure before the external marker", "consumer failed early")
    output = report["tasks"]["producer"]["outputs"]["return"]
    digest = output["digest"].removeprefix("sha256:")
    require(output["representation"] == "external" and output["store"].startswith("local-"),
            f"producer bytes are not a local store object: {output}")
    blob = cas / "sha256" / digest[:2] / digest[2:]
    encoded = blob.read_bytes()
    require(hashlib.sha256(encoded).hexdigest() == digest and len(encoded) == output["size"],
            "the store object is not the accepted digest and size")
    return blob


def check_journey(cwd, flow, python, env):
    source = cwd / "dag.py"
    source.write_text(ENGINE_DAG, encoding="utf-8")
    payload = cwd / "producer-input"
    payload.write_bytes(ENGINE_PAYLOAD)
    db = cwd / "engine.sqlite"
    store = EngineStore(cwd, env, path=db)
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    sdk = [python, "-I", "-c", ENGINE_SDK]

    def invoke(label, argv, *, code=0, error=None):
        return command(label, argv, cwd, env, code=code, error=error)

    original = json.loads(invoke("SDK run", [*sdk, "run", source, db, cas], code=1))
    blob = check_engine_original(original, cas)
    accepted = blob.read_bytes()
    effects = {"producer": 1, "consumer": 1, "verified": 1}
    check_effects(cwd, effects)
    identity, revision, receipts, _ = store.facts("parent")
    require(receipts.keys() == {"producer", *ENGINE_SCALARS}, "incorrect parent successes")

    # Change inputs external to the unchanged DAG. Recomputing the producer
    # would now return different bytes; the rerun consumer can succeed.
    payload.write_bytes(b"different bytes on producer re-execution")
    (cwd / "ready").touch()
    select = [flow, "rerun", source, "--db", db, "--parent", "parent", "--from", "consumer"]
    with_root = [*select, "--artifact-root", cas]
    retained = store.snapshot()

    def refuse(label, argv):
        require(not invoke(label, [*argv, "--run-id", "refused"], code=2,
                           error="RERUN_MISSING_PREREQUISITE"), f"{label} returned a report")
        check_effects(cwd, effects)
        require(store.snapshot() == retained, f"{label} wrote the deployment")

    # The producer's bytes verify only against the store holding them.
    refuse("retained bytes without a store", select)
    wrong_root = cwd / "other-cas"
    wrong_root.mkdir(mode=0o700)
    refuse("retained bytes in another store", [*select, "--artifact-root", wrong_root])
    saved = cwd / "saved-blob"
    blob.rename(saved)
    try:
        refuse("missing retained bytes", with_root)
        # Keep size and permissions valid so checked content, not just metadata,
        # is required to catch this corruption.
        blob.write_bytes(bytes([accepted[0] ^ 1]) + accepted[1:])
        blob.chmod(0o400)
        refuse("corrupt retained bytes", with_root)
    finally:
        blob.unlink(missing_ok=True)
        saved.replace(blob)

    actions = {"consumer": ("run", "selected"), "producer": ("bind", "reused"),
               **{task: ("bind", "reused") for task in ENGINE_SCALARS}}
    dry = check_decision(json.loads(invoke("CLI dry-run", [*with_root, "--dry-run"])),
                         revision, receipts, actions)
    require(store.snapshot() == retained, "dry-run wrote the deployment")
    check_effects(cwd, effects)
    reports = {"parent": original}
    for run, argv in (
        ("target", [*with_root, "--run-id", "target"]),
        ("sdk-target", [*sdk, "rerun", source, db, cas, "sdk-target"]),
    ):
        reply = json.loads(invoke(f"selected rerun to {run}", argv))
        require(reply["dry_run"] is False and reply["decision"] == dry,
                f"{run}: the rerun took another decision than its plan")
        report = check_engine_run(reply["report"], {
            **ENGINE_SCALARS, "producer": ("succeeded", NO_VALUE),
            "consumer": ("succeeded", len(ENGINE_PAYLOAD)),
        })
        require(report["tasks"]["producer"]["outputs"] == original["tasks"]["producer"]["outputs"],
                f"{run}: the bound producer is not the parent's exact bytes")
        check_linked_facts(store, run, identity, revision, receipts, ["consumer"],
                           ["producer", *ENGINE_SCALARS])
        reports[run] = report
        effects["consumer"] += 1
        effects["verified"] += 1
        check_effects(cwd, effects)
        require(blob.read_bytes() == accepted, "rerun changed the accepted bytes")
    require(store.facts("parent")[2] == receipts, "rerun changed the parent")

    # Missing bytes of a settled run: resume has nothing left to dispatch.
    blob.rename(saved)
    try:
        resumed = json.loads(invoke(
            "resume of a settled run with missing bytes",
            [flow, "resume", source, "--db", db, "--artifact-root", cas, "--run-id", "parent"],
            code=1,
        ))
        require(resumed == original, "missing settled bytes changed resume")
        check_effects(cwd, effects)
    finally:
        saved.replace(blob)
    before = store.snapshot()
    source.unlink()
    cas.rename(cwd / "unavailable-cas")
    for run, report in reports.items():
        for argv in ([flow, "inspect", "--db", db, "--run-id", run], [*sdk, "inspect", db, run]):
            require(json.loads(invoke("passive inspect with the store unavailable", argv))
                    == report, f"passive inspect altered the report of {run}")
    require(store.snapshot() == before, "inspect wrote the deployment")
    require(not cas.exists(), "inspect recreated the unavailable store")
    check_effects(cwd, effects)


def check_bounds(cwd, flow, python, env):
    source = cwd / "dag.py"
    source.write_text(ENGINE_DAG, encoding="utf-8")
    payload = cwd / "producer-input"
    payload.write_bytes(ENGINE_PAYLOAD)
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    cli = [flow, "run", source]
    # A missing endpoint is refused before the store or any body.
    no_dsn = {key: value for key, value in env.items() if key != "RUSTFLOW_POSTGRES_DSN"}
    require(
        not command("CLI PostgreSQL without endpoint refused",
                    [*cli, "--postgres", "--artifact-root", cas], cwd, no_dsn, code=2),
        "CLI PostgreSQL without endpoint returned a report",
    )
    command("SDK PostgreSQL without endpoint refused",
            [python, "-I", "-c", ENGINE_SDK, "postgres", source, cas], cwd, no_dsn, code=2)
    check_effects(cwd, {})
    require(not list(cas.iterdir()), "missing PostgreSQL endpoint modified the store")

    # Bytes above the inline limit need a store: without one the producer
    # fails at its output and the consumer never runs.
    report = json.loads(command("bytes above the inline limit without a store",
                                [*cli, "--db", cwd / "off.sqlite"], cwd, env, code=1))
    check_engine_run(report, {
        **ENGINE_SCALARS, "producer": ("failed", NO_VALUE), "consumer": ("upstream_failed", NO_VALUE),
    })
    require(report["tasks"]["producer"]["failure_class"] == "output_too_large",
            f"producer did not fail at its output: {report}")
    # Small bytes stay inline: no store object, the consumer gets them.
    small = cwd / "small"
    small.mkdir()
    (small / "dag.py").write_text(DAG, encoding="utf-8")
    (small / "producer-input").write_bytes(PAYLOAD)
    (small / "ready").touch()
    report = json.loads(command("inline bytes", [flow, "run", small / "dag.py", "--db",
                                                 small / "inline.sqlite"], small, env))
    check_engine_run(report, {
        **ENGINE_SCALARS, "producer": ("succeeded", NO_VALUE), "consumer": ("succeeded", len(PAYLOAD)),
    })
    require(report["tasks"]["producer"]["outputs"]["return"]["representation"] == "inline",
            "small bytes did not stay inline")
    check_effects(cwd, {"producer": 1})
    require(not list(cas.rglob("sha256/*/*")), "a failed output installed a store object")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-artifact-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            flow, python = install(root, wheel, env)
            for check in (check_journey, check_bounds):
                cwd = root / check.__name__
                cwd.mkdir()
                check(cwd, flow, python, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(f"FAIL installed ordinary artifact (SQLite): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed ordinary artifact (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
