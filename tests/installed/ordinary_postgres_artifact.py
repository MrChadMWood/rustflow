"""Qualify bounded local artifacts on an installed wheel and socket-only PG16."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import FIXTURES, NO_VALUE, ROOT, check_report, require
from ordinary_artifact_recompute import check_artifact
from ordinary_cancel import check_ack
from ordinary_postgres_rerun import facts
from ordinary_resume import lose_runner
from ordinary_rerun import check_plan, install
from postgres_preview import Journey

OLD = bytes(range(256)) * 8  # All octets at the exact 2 KiB limit.
NEW = OLD[::-1]
CORRUPT = bytes([OLD[0] ^ 1]) + OLD[1:]
DAG = FIXTURES / "postgres_artifact.py"
CONSUMER = "z_consumer"
PENDING = ("pending", NO_VALUE)
HELD = ("held", NO_VALUE)
ACCEPTED_GATE = ("succeeded", False)


def check_effects(cwd, counts):
    actual = {path.stem: path.read_bytes() for path in cwd.glob("*.effect")}
    require(
        actual == {name: b"once\n" * count for name, count in counts.items()},
        f"unexpected task effects: {actual}",
    )


def producer_acceptance(journey, db):
    return json.loads(
        journey.sql(
            db,
            "SELECT to_jsonb(acceptance) FROM flow_native_v1.acceptance "
            "WHERE succeeded AND task = 'producer'",
        )
    )


def check_journey(journey):
    cwd = journey.root / "work"
    cwd.mkdir()
    source, imports, cas = (cwd / name for name in ("dag.py", "source-imports", "cas"))
    cas.mkdir(mode=0o700)
    exact_source = DAG.read_bytes()
    source.write_bytes(exact_source)
    producer_input = cwd / "producer-input"
    producer_input.write_bytes(OLD)
    sdk_file = cwd / "sdk.py"
    shutil.copyfile(FIXTURES / "postgres_artifact_sdk.py", sdk_file)
    sdk = [journey.flow.with_name("python"), "-I", sdk_file]

    parent = "artifact_source"
    linked = "artifact_linked"
    recomputed = "artifact_recomputed"
    for db in (parent, linked, recomputed):
        journey.sql("postgres", f"CREATE DATABASE {db}")
    empty = journey.snapshot(linked)
    flow = journey.flow
    opt = ["--postgres", "--artifact-root", cas]
    inspect = [flow, "inspect", "--postgres"]
    ordinary = [flow, "resume", source, *opt, "--workers", "2"]
    continuation = [flow, "resume-linked", source, *opt, "--workers", "2"]

    def invoke(label, argv, *, db=parent, code=0):
        return journey.command(
            label, argv, cwd=cwd, env=journey.flow_env(db), code=code
        )

    def refused(label, argv, *, db=parent):
        require(not invoke(label, argv, db=db, code=2).strip(), f"{label}: report")

    def interrupt(argv, db, barrier):
        def hold():
            check_ack(
                invoke(
                    "fence live barrier", [flow, "cancel", barrier, "--postgres"], db=db
                ),
                barrier,
                "held",
            )
            require(not (cwd / "late_return.effect").exists(), "barrier released early")

        # Both run and rerun use the parent DSN; rerun names its separate target.
        lose_runner(argv, cwd, journey.flow_env(parent), flow, hold, held_task=barrier)
        (cwd / "release").unlink()
        (cwd / "late_return.effect").unlink()  # lose_runner checked the fenced return.

    def select(*tasks):
        return [
            flow,
            "rerun",
            source,
            *opt,
            *(arg for task in tasks for arg in ("--task", task)),
        ]

    interrupt([flow, "run", source, *opt, "--workers", "1"], parent, "pause")
    original = json.loads(invoke("inspect interrupted ordinary run", inspect))
    ordinary_states = {"gate": ACCEPTED_GATE, "pause": HELD, CONSUMER: PENDING}
    ref, relative = check_artifact(original, OLD, ordinary_states)
    blob = cas / relative
    require(blob.read_bytes() == OLD, "producer did not persist exact bytes")
    effects = {"gate_ok": 1, "producer": 1, "pause": 1}
    check_effects(cwd, effects)
    prior_acceptance = producer_acceptance(journey, parent)
    identity, run, revision, receipts = facts(journey, parent)
    require(receipts.keys() == {"gate", "producer"}, "wrong original receipts")
    retained = journey.snapshot(parent)
    imported = imports.read_bytes()
    require(imported, "import probe missed original source execution")
    producer_input.unlink()  # Any implicit recomputation must fail.

    def unchanged(db, snapshot, label):
        require(journey.snapshot(db) == snapshot, f"{label}: changed {db}")
        require(imports.read_bytes() == imported, f"{label}: imported task source")
        check_effects(cwd, effects)

    unused = cwd / "unused-cas"
    unused.mkdir(mode=0o700)
    refused(
        "occupied database with fresh CAS",
        [flow, "run", source, "--postgres", "--artifact-root", unused],
    )
    require(not list(unused.iterdir()), "occupied database initialized the CAS")
    unchanged(parent, retained, "occupied run refusal")

    backup = journey.root / "external backup.bin"
    backup.write_bytes(blob.read_bytes())
    wrong = journey.root / "wrong-backup.bin"
    wrong.write_bytes(CORRUPT)
    populated = set(cas.rglob("*"))
    absent = populated - {blob}

    def substitute_corrupt_copy():
        blob.write_bytes(CORRUPT)
        blob.chmod(0o400)  # Identical length and valid mode: must check the digest.

    blob.unlink()
    for condition in ("missing", "corrupt"):
        if condition == "corrupt":
            substitute_corrupt_copy()
        refused(f"{condition} ordinary resume input", ordinary)
        unchanged(parent, retained, condition)
        for mode in (["--dry-run"], ["--target-database", linked]):
            refused(f"{condition} selected input", [*select(CONSUMER), *mode])
            unchanged(parent, retained, condition)
            require(
                journey.snapshot(linked) == empty, "rerun refusal wrote target state"
            )
        require(
            set(cas.rglob("*")) == (absent if condition == "missing" else populated)
            and (condition == "missing" or blob.read_bytes() == CORRUPT),
            "preflight changed CAS",
        )

    def restore(file):
        return [flow, "artifact-restore", "producer", file, *opt]

    source.unlink()  # No DAG source, producer input, or worker dispatch during restore.
    occupied = blob.stat()
    refused("exact backup cannot overwrite corrupt object", restore(backup))
    after = blob.stat()
    require(
        blob.read_bytes() == CORRUPT
        and (after.st_ino, after.st_mode, after.st_mtime_ns)
        == (occupied.st_ino, occupied.st_mode, occupied.st_mtime_ns)
        and set(cas.rglob("*")) == populated,
        "restore changed the corrupt occupied slot",
    )
    unchanged(parent, retained, "occupied restore refusal")
    blob.unlink()
    refused("same-length wrong backup cannot fill missing slot", restore(wrong))
    require(set(cas.rglob("*")) == absent, "wrong backup changed CAS")
    unchanged(parent, retained, "wrong backup refusal")
    expected = {"version": 1, "task": "producer", "artifact": ref}

    def restored(label, argv):
        require(not blob.exists(), f"{label}: must start with missing bytes")
        reply = json.loads(invoke(label, argv))
        require(
            type(reply["version"]) is int and reply == expected,
            f"{label}: wrong restore report",
        )
        require(
            blob.read_bytes() == backup.read_bytes() == OLD
            and set(cas.rglob("*")) == populated,
            "restore did not fill only the exact accepted slot",
        )
        unchanged(parent, retained, label)

    restored("source-free CLI restore", restore(backup))
    blob.unlink()  # Each public entry point must actually restore missing bytes.
    restored("source-free SDK restore", [*sdk, "restore", backup, cas])
    source.write_bytes(exact_source)

    finished = json.loads(invoke("resume on a separate worker", ordinary, code=1))
    consumed = ("succeeded", OLD[0])
    require(
        check_artifact(finished, OLD, {**ordinary_states, CONSUMER: consumed})[0] == ref
        and finished["tasks"]["producer"] == original["tasks"]["producer"]
        and finished["tasks"][CONSUMER]["worker"]
        != original["tasks"]["producer"]["worker"]
        and producer_acceptance(journey, parent) == prior_acceptance,
        "ordinary resume did not use the original receipt on an independent worker",
    )
    effects[CONSUMER] = 1
    check_effects(cwd, effects)
    retained = journey.snapshot(parent)

    tasks = ["gate", CONSUMER]
    selected = select(*tasks)
    dry = json.loads(
        invoke("preview retained artifact reuse", [*selected, "--dry-run"])
    )
    lineage = check_plan(
        dry, identity, revision, tasks, {CONSUMER: {"producer": receipts["producer"]}}
    )
    (cwd / "block-linked").touch()
    interrupt(
        [*selected, "--target-database", linked, "--workers", "1"], linked, "gate"
    )
    effects["gate"] = 1
    check_effects(cwd, effects)
    require(journey.snapshot(parent) == retained, "rerun wrote parent state")

    def linked_report(label, argv, state, *, code=0):
        report = json.loads(invoke(label, argv, db=linked, code=code))
        require(report["rerun"] == lineage, f"{label}: changed linked lineage")
        check_report(
            json.dumps({key: val for key, val in report.items() if key != "rerun"}),
            {"gate": HELD, CONSUMER: state},
        )
        return report

    linked_report("inspect interrupted selected run", inspect, PENDING)
    linked_before = journey.snapshot(linked)
    imported = imports.read_bytes()
    # The linked DB must resume from its exact pinned metadata without a parent connection.
    journey.sql("postgres", f"ALTER DATABASE {parent} WITH ALLOW_CONNECTIONS false")
    try:
        blob.unlink()
        refused("missing linked resume input", continuation, db=linked)
        unchanged(linked, linked_before, "missing linked input")
        require(set(cas.rglob("*")) == absent, "missing linked preflight changed CAS")
        substitute_corrupt_copy()
        refused("corrupt linked resume input", continuation, db=linked)
        unchanged(linked, linked_before, "corrupt linked input")
        require(
            blob.read_bytes() == CORRUPT and set(cas.rglob("*")) == populated,
            "corrupt linked preflight changed CAS",
        )
        blob.unlink()
    finally:
        journey.sql("postgres", f"ALTER DATABASE {parent} WITH ALLOW_CONNECTIONS true")
    invoke("restore retained bytes before linked continuation", restore(backup))
    backup.unlink()
    journey.sql("postgres", f"ALTER DATABASE {parent} WITH ALLOW_CONNECTIONS false")
    try:
        linked_finished = linked_report(
            "resume without parent access", continuation, consumed, code=1
        )
    finally:
        journey.sql("postgres", f"ALTER DATABASE {parent} WITH ALLOW_CONNECTIONS true")
    effects[CONSUMER] += 1
    check_effects(cwd, effects)
    require(journey.snapshot(parent) == retained, "linked resume wrote parent state")
    require(blob.read_bytes() == OLD, "retained reads changed the restored bytes")

    # Upstream expansion cannot repeat an accepted producer just because its bytes are gone.
    blob.unlink()
    producer_input.write_bytes(NEW)
    (cwd / "expect-new").touch()
    imported = imports.read_bytes()
    recompute_empty = journey.snapshot(recomputed)
    destination = ["--target-database", recomputed]
    refused(
        "implicit producer recomputation",
        [*select(CONSUMER), "--include-upstream", *destination],
    )
    unchanged(parent, retained, "implicit recomputation refusal")
    require(
        journey.snapshot(recomputed) == recompute_empty,
        "refused recomputation wrote target",
    )
    selected_tasks = ["producer", CONSUMER]
    explicit = select(*selected_tasks)
    dry = json.loads(invoke("preview explicit recomputation", [*explicit, "--dry-run"]))
    require(
        json.loads(
            invoke(
                "SDK recomputation preview",
                [*sdk, "dry-run", source, cas, *selected_tasks],
            )
        )
        == dry,
        "SDK preview did not report the same prior provenance",
    )
    exact_lineage = dry["rerun"].copy()
    require(
        exact_lineage.pop("recomputed", None)
        == {"producer": {**receipts["producer"], "artifact": ref}},
        "preview failed to record the exact original commit, outcome, and artifact",
    )
    check_plan({**dry, "rerun": exact_lineage}, identity, revision, selected_tasks, {})
    unchanged(parent, retained, "recomputation preview")
    require(
        journey.snapshot(recomputed) == recompute_empty,
        "preview wrote recompute target",
    )
    require(set(cas.rglob("*")) == absent, "recomputation preflight changed CAS")

    result = json.loads(
        invoke("explicitly recompute producer", [*explicit, *destination])
    )
    require(
        result["rerun"] == dry["rerun"], "recomputation changed the preview provenance"
    )
    new_ref, new_relative = check_artifact(
        {key: val for key, val in result.items() if key != "rerun"},
        NEW,
        {CONSUMER: ("succeeded", NEW[0])},
        workspace=ref["workspace_id"],
    )
    new_blob = cas / new_relative
    require(
        new_ref != ref
        and new_blob.read_bytes() == NEW
        and set(cas.rglob("*")) == absent | {new_blob},
        "recomputation did not install only the new exact bytes",
    )
    target_id, target_run, target_revision, new_receipts = facts(journey, recomputed)
    require(
        target_id["namespace"] == identity["namespace"]
        and target_id["incarnation"] != identity["incarnation"]
        and target_run == run
        and target_revision == exact_lineage["revision"]
        and new_receipts.keys() == set(selected_tasks)
        and all(
            new_receipts["producer"][pin] != receipts["producer"][pin]
            for pin in ("commit", "outcome")
        ),
        "recompute target lacks a fresh producer receipt and linked revision",
    )
    effects["producer"] += 1
    effects[CONSUMER] += 1
    require(journey.snapshot(parent) == retained, "recomputation wrote parent state")

    source.unlink()
    cas.rename(cwd / "unavailable-cas")
    for db, expected in (
        (parent, finished),
        (linked, linked_finished),
        (recomputed, result),
    ):
        before = journey.snapshot(db)
        imported = imports.read_bytes()
        journey.sql(
            "postgres", f"ALTER DATABASE {db} SET default_transaction_read_only = on"
        )
        for argv in (inspect, [*sdk, "inspect"]):
            actual = json.loads(invoke("source-free and CAS-free inspect", argv, db=db))
            require(actual == expected, f"inspect changed the retained report for {db}")
        unchanged(db, before, "passive inspection")
    require(not cas.exists(), "inspect recreated the unavailable artifact root")


def check_bounds(journey):
    db = "artifact_oversize"
    journey.sql("postgres", f"CREATE DATABASE {db}")
    cwd = journey.root / "bounds"
    cwd.mkdir()
    source, cas = cwd / "dag.py", cwd / "cas"
    shutil.copyfile(DAG, source)
    cas.mkdir(mode=0o700)
    (cwd / "producer-input").write_bytes(OLD + b"x")
    check_report(
        journey.command(
            "reject 2049-byte return",
            [*journey.run_args(source), "--artifact-root", cas],
            cwd=cwd,
            env=journey.flow_env(db),
            code=1,
        ),
        {
            "gate": ACCEPTED_GATE,
            "producer": ("failed", NO_VALUE),
            "pause": ("blocked", NO_VALUE),
            CONSUMER: ("blocked", NO_VALUE),
        },
    )
    check_effects(cwd, {"gate_ok": 1, "producer": 1})
    require(not list(cas.glob("*/blob-*")), "oversized result installed a CAS object")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached PostgreSQL 16 Docker image"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker")
    if docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-artifact-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            require(
                len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                "set TMPDIR to a shorter path for Unix sockets",
            )
            journey = Journey(root, Path(docker).resolve())
            install(
                root, wheel, journey.env
            )  # Includes the passive source-import probe.
            with journey.server(args.image) as version:
                check_bounds(journey)
                check_journey(journey)
    except (
        AssertionError,
        KeyError,
        OSError,
        ValueError,
        subprocess.TimeoutExpired,
    ) as error:
        print(
            f"FAIL installed ordinary artifact (PostgreSQL): {error}", file=sys.stderr
        )
        return 1
    print(f"PASS installed ordinary artifact (PostgreSQL {version}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
