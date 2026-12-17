"""Exercise installed owner-issued orders capture on dedicated PostgreSQL."""

import argparse
import json
import shutil
import sys
import tempfile
from pathlib import Path

from incremental_capture import canonical, digest
from local_preview import ROOT, require
from ordinary_capture_declaration import COLUMNS, DECLARATION, ROW, SCHEMA, STREAM, private_file
from ordinary_landing_schema import ENCODING, FIELDS, V2
from ordinary_rerun import install
from postgres_preview import Journey

DATABASE = "owner_orders_capture"


def journey(root, wheel, pg):
    flow, _ = install(root, wheel, pg.env)
    pg.sql("postgres", f"CREATE DATABASE {DATABASE}")
    workspace = root / "capture"

    def invoke(operation, *args, code=0):
        report = pg.command(
            f"capture {operation}", [flow, "capture", operation, workspace, "--postgres", *args],
            env=pg.flow_env(DATABASE), code=code,
        )
        require(code == 0 or not report, "refusal produced an acceptance report")
        return json.loads(report) if code == 0 else None

    initialized = invoke("init")
    deployment = {field: initialized[field] for field in ("namespace", "incarnation")}
    require(not (workspace / "native.sqlite").exists(), "used a SQLite metadata fallback")
    declaration = private_file(root / "extract.py", DECLARATION)
    revised = private_file(root / "revised.py", DECLARATION + b"\n# Different definition.\n")

    def operands(label, revision, after, through, coverage, *, pinned_declaration=None,
                 crossed=False, columns=COLUMNS, rows=(ROW,)):
        raw = canonical({
            "stream": STREAM, "sealed_through": through, "columns": columns, "changes": rows,
        })
        snapshot = private_file(root / f"{label}.json", b"substituted snapshot" if crossed else raw)
        plan = {
            "version": 2 if pinned_declaration is not None else 1, "deployment": deployment,
            "expected_revision": revision, "after": after, "through": through,
            "snapshot_sha256": digest(raw),
            "schema": digest(canonical(["fixture-order-columns-v1", columns])),
            "coverage": coverage,
        }
        if pinned_declaration is not None:
            plan["declaration_sha256"] = digest(pinned_declaration.read_bytes())
        return plan, private_file(root / f"{label}-plan.json", canonical(plan)), snapshot

    def poll(plan, snapshot, path=None, *, code=0):
        args = ["--plan", plan, "--snapshot", snapshot]
        if path is not None:
            args.extend(("--declaration", path))
        return invoke("ordinary-poll", *args, code=code)

    def landing(plan, commit, materialization, *, code=0):
        return invoke(
            "ordinary-receipt", "--plan", plan, "--landing-schema",
            "--commit", commit, "--materialization", materialization, code=code,
        )

    def retained():
        return pg.sql(DATABASE, """
            SELECT state, epoch, definition, inputs FROM flow_native_v1.invocation ORDER BY run;
            SELECT commit_id, captured, bundled, outcome FROM flow_native_v1.acceptance ORDER BY commit_id;
            SELECT revision, next_cursor, commit_id FROM flow_native_v1.source_capture ORDER BY revision;
        """)

    first_issued, first_plan, first_snapshot = operands(
        "batch", 0, 0, 1, "batch", pinned_declaration=declaration,
    )
    first = poll(first_plan, first_snapshot, declaration)
    require(first["status"] == "accepted" and first["revision"] == 1,
            "nonempty poll did not publish")
    [materialization] = first["materializations"]
    require(materialization.startswith("materialization:sha256:"), "wrong landing identity")
    receipt = first["receipt"]["completion"]
    require(receipt["fence"]["deployment"] == deployment and receipt["fence"]["epoch"] == 1,
            "wrong original admitted fence")
    bundle = json.loads(pg.sql(DATABASE, """
        SELECT convert_from(bundle, 'UTF8') FROM flow_native_v1.acceptance
        WHERE commit_id = 'ordinary-orders-capture-v1:0:accepted'
    """))
    [output] = bundle["outputs"]
    artifact = output["artifact"]
    exact = b'[{"seq":1,"order":"A-17","quantity":2}]'
    require(artifact["backend"] == "local" and artifact["workspace_id"] == deployment["namespace"]
            and artifact["blob_digest"] == digest(exact) and int(artifact["byte_count"]) == len(exact),
            "PostgreSQL did not retain the exact local artifact reference")
    blob = workspace / "cas" / deployment["namespace"] / f"blob-{digest(exact)[7:]}"
    require(blob.read_bytes() == exact, "the private CAS has different bytes")

    head = retained()
    _, wrong_plan, wrong_snapshot = operands("wrong-cursor", 1, 2, 3, "empty")
    poll(wrong_plan, wrong_snapshot, code=2)
    require(retained() == head, "wrong predecessor cursor admitted work")
    _, empty_plan, empty_snapshot = operands("empty", 1, 1, 2, "empty")
    empty = poll(empty_plan, empty_snapshot)
    require(empty["status"] == "accepted" and empty["revision"] == 2
            and empty["materializations"] == [], "explicit empty poll created coverage or failed")
    cursor = digest(f"fixture-order-sequence-v1\0{STREAM}\0{2}".encode())
    require(cursor in retained(), "explicit empty poll did not advance the exact source cursor")

    later_issued, later_plan, later_snapshot = operands(
        "later", 2, 2, 3, "batch", columns=V2, rows=(dict(ROW, seq=3),),
    )
    later = poll(later_plan, later_snapshot)
    [later_materialization] = later["materializations"]
    later_exact = b'[{"seq":3,"order":"A-17","quantity":2}]'

    expected, held_plan, held_source = operands(
        "held", 3, 3, 4, "batch", pinned_declaration=declaration, crossed=True,
    )
    poll(held_plan, held_source, declaration, code=2)
    held = invoke("ordinary-receipt", "--plan", held_plan)
    require(held["status"] == "held", f"source substitution did not hold its attempt: {held}")
    durable = retained()
    for field, value, path in (
        ("snapshot_sha256", digest(held_source.read_bytes()), declaration),
        ("declaration_sha256", digest(revised.read_bytes()), revised),
    ):
        replacement = private_file(root / "replacement.json", canonical({**expected, field: value}))
        poll(replacement, held_source, path, code=2)
    poll(held_plan, held_source, declaration, code=2)
    require(retained() == durable, "replacement changed the held attempt or advanced the source")

    first_snapshot.unlink()
    empty_snapshot.unlink()
    later_snapshot.unlink()
    declaration.unlink()
    pg.sql("postgres", f"ALTER DATABASE {DATABASE} SET default_transaction_read_only = on")

    observed = landing(first_plan, first["commit"], materialization)
    observed_later = landing(later_plan, later["commit"], later_materialization)
    shape = {
        "encoding": ENCODING, "fields": FIELDS,
        "digest": digest(json.dumps([ENCODING, FIELDS], separators=(",", ":")).encode()),
    }
    for report, receipt in ((observed, first), (observed_later, later)):
        require({key: value for key, value in report.items() if key != "landing"} == receipt,
                "landing inspection changed the metadata receipt")
        [expected_materialization] = receipt["materializations"]
        require(report["landing"]["materialization"] == expected_materialization
                and report["landing"]["schema"] == shape, "wrong exact landing or byte-derived shape")
    require(observed["landing"]["artifact"] == artifact
            and observed_later["landing"]["artifact"]["blob_digest"] == digest(later_exact)
            and observed["schema"] == SCHEMA
            and observed_later["schema"] == later_issued["schema"] != SCHEMA,
            "source declarations and actual output artifacts did not retain their separate identities")

    crossed_plan = private_file(root / "crossed-plan.json", canonical({
        **first_issued, "snapshot_sha256": digest(b"wrong source pin"),
    }))
    landing(crossed_plan, first["commit"], materialization, code=2)
    landing(first_plan, later["commit"], materialization, code=2)
    landing(first_plan, first["commit"], later_materialization, code=2)
    landing(empty_plan, empty["commit"], materialization, code=2)
    landing(held_plan, later["commit"], later_materialization, code=2)

    backup = root / "offline-blob"
    blob.rename(backup)
    landing(first_plan, first["commit"], materialization, code=2)
    require(not blob.exists() and invoke("ordinary-receipt", "--plan", first_plan) == first,
            "a missing blob was repaired or changed the metadata receipt")
    backup.rename(blob)
    require(landing(first_plan, first["commit"], materialization) == observed,
            "restoring the exact bytes changed the observation")

    cas = workspace / "cas"
    cas.rename(root / "offline-cas")
    landing(first_plan, first["commit"], materialization, code=2)
    require(not cas.exists(), "landing inspection recreated the CAS")
    for plan, snapshot, report in ((first_plan, first_snapshot, first),
                                   (empty_plan, empty_snapshot, empty),
                                   (later_plan, later_snapshot, later)):
        require(invoke("ordinary-receipt", "--plan", plan) == report, "reopen changed the receipt")
        require(poll(plan, snapshot) == report, "exact retry changed the original receipt")
    require(invoke("ordinary-receipt", "--plan", held_plan) == held, "readback changed the hold")
    require(retained() == durable, "source-free reads wrote to PostgreSQL")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4", help="cached PostgreSQL image")
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-owned-capture-") as temporary:
            root = Path(temporary).resolve()
            docker = shutil.which("docker")
            require(docker, "Docker with a cached PostgreSQL image is required")
            pg = Journey(root, Path(docker))
            with pg.server(options.image):
                journey(root, wheel, pg)
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(f"FAIL installed ordinary stock capture (PostgreSQL): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary stock capture (PostgreSQL): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
