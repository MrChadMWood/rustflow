"""Validate an offline dump/load of settled configured PostgreSQL JSON."""

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from ordinary_cancel import check_ack
from ordinary_objects import check_object
from ordinary_placed_json_cancel import read_cut
from ordinary_placed_json_recovery import CANCELLED, add_cancelled_leaf, cancel_leaf, check_cancelled
from ordinary_postgres_placed_json_retry import Case, waiting
from ordinary_placed_json_retry import CLASSIFIED
from ordinary_recovery import copy_postgres
from ordinary_rerun import check_effects
from ordinary_resume import wait_for
from ordinary_retry import wait_until_eligible
from postgres_preview import DSN, ROOT, Journey, require
from preview_matrix import POSTGRES_IMAGE

DELAY = 2500
SDK_VALIDATE = """\
import json
import sys
from flow_sdk.local import recovery_validate

print(json.dumps(recovery_validate(sys.argv[1], postgres=True, artifact_root=sys.argv[2])))
"""


def identity(journey, db):
    return json.loads(journey.sql(db, """
        SELECT json_build_object('version',1,'namespace',namespace,
                                 'incarnation',incarnation,'active',active)
        FROM flow_native_v1.deployment
    """))


def retained_rows(journey, db):
    # A dump/load can normalize how PostgreSQL prints equivalent CHECK
    # expressions. Compare exact retained rows and let validation check DDL.
    tables = (
        "deployment", "deployment_incarnation", "local_preview_v1", "preview_object_plan",
        "placement_head", "placement_policy", "worker", "invocation", "attempt",
        "acceptance", "outcome_outbox",
    )
    fields = ", ".join(
        f"'{name}', (SELECT jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)) FROM flow_native_v1.{name} t)"
        for name in tables
    )
    return json.loads(journey.sql(db, f"SELECT jsonb_build_object({fields})"))


def recovery(case, operation, db=None, *, expected=None, cas=False, code=0):
    db = db or case.name
    args = [case.journey.flow, f"recovery-{operation}", "--postgres"]
    if expected is not None:
        args.extend(("--expect-incarnation", expected))
    if cas:
        args.extend(("--artifact-root", case.cas))
    out = case.journey.command(
        f"recovery-{operation}", args, cwd=case.cwd, env=case.journey.flow_env(db), code=code,
    )
    if code:
        require(not out, "refusal emitted a recovery acknowledgement")
        return None
    return json.loads(out)


def settle(case):
    add_cancelled_leaf(case)
    case.place()
    release = case.cwd / "release"
    with subprocess.Popen(case.args("run"), cwd=case.cwd, env=case.env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as original:
        try:
            wait_for(case.cwd / "started", original)
            active = identity(case.journey, case.name)
            live = case.native()
            recovery(case, "status", code=2)
            recovery(case, "deactivate", expected=active["incarnation"], code=2)
            require(case.native() == live and identity(case.journey, case.name) == active,
                    "refused recovery changed live authority")
        finally:
            release.touch()
        stdout, stderr = original.communicate(timeout=10)
        require(original.returncode == 1 and not stderr, "expected a classified retry")
    pending = case.native()
    retry = waiting(json.loads(stdout), pending, DELAY)
    recovery(case, "deactivate", expected=active["incarnation"], code=2)
    require(case.native() == pending and identity(case.journey, case.name) == active,
            "refused recovery changed the waiting retry")
    cancel_leaf(case, lambda: read_cut(case.journey, case.name, True), lambda: case.journey.command(
        "cancel the idle leaf", [case.journey.flow, "cancel", CANCELLED, "--postgres"],
        cwd=case.cwd, env=case.env,
    ))
    wait_until_eligible(retry[-1], max_delay_ms=DELAY)
    case.place(1)
    completed = case.report("resume", code=1)
    check_cancelled(completed, read_cut(case.journey, case.name, True))
    require(completed["placement_revision"] == 2, "expected two policy revisions")
    check_effects(case.cwd, {"producer": 1, "recover": 2, "consumer": 1})
    require(retry in case.native()["attempts"], "completed graph did not preserve retry")
    return active, completed


def check_copy(case):
    journey = case.journey
    active, completed = settle(case)
    retained = case.native()
    blob = check_object(completed["tasks"]["producer"], "json", case.cas)
    check_object(completed["tasks"]["recover"], "json", case.cas)
    original_bytes = blob.read_bytes()
    incarnation = active["incarnation"]
    inactive = {**active, "active": False}
    require(recovery(case, "status") == active, "wrong original authority")
    recovery(case, "deactivate", expected="stale", code=2)
    recovery(case, "validate", expected=incarnation, cas=True, code=2)
    require(case.native() == retained and identity(journey, case.name) == active,
            "stale or active validation changed authority")

    source, policy = case.source.read_bytes(), case.policy.read_bytes()
    case.source.unlink()
    case.policy.unlink()
    require(recovery(case, "deactivate", expected=incarnation) == inactive
            and recovery(case, "deactivate", expected=incarnation) == inactive
            and case.native() == retained, "deactivation changed settled history")

    target = "placed_passive_copy"
    journey.sql("postgres", f"CREATE DATABASE {target}")
    copy_postgres(journey, case.name, target)
    original_rows = retained_rows(journey, case.name)
    require(retained_rows(journey, target) == original_rows
            and recovery(case, "status", target) == inactive,
            "the copy did not preserve the original inactive database")
    snapshots = {db: journey.snapshot(db) for db in (case.name, target)}
    recovery(case, "validate", target, expected="stale", cas=True, code=2)
    recovery(case, "validate", target, expected=incarnation, code=2)
    require(recovery(case, "validate", target, expected=incarnation, cas=True) == inactive,
            "exact bytes and retained placement did not validate")

    # The SDK also validates the dump from a role with SELECT access only.
    journey.sql(target, """
        CREATE ROLE passive_reader LOGIN;
        GRANT USAGE ON SCHEMA flow_native_v1 TO passive_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO passive_reader;
    """)
    env = journey.flow_env(target)
    env[DSN] = env[DSN].replace("user=postgres", "user=passive_reader")
    out = journey.command("SDK validation with a read-only role", [
        journey.flow.with_name("python"), "-I", "-c", SDK_VALIDATE, incarnation, case.cas,
    ], cwd=case.cwd, env=env)
    require(json.loads(out) == inactive, "SDK validation changed the original identity")

    offline = case.cwd / "offline-blob"
    blob.rename(offline)
    try:
        recovery(case, "validate", target, expected=incarnation, cas=True, code=2)
        blob.write_bytes(bytes([original_bytes[0] ^ 1]) + original_bytes[1:])
        blob.chmod(0o400)
        recovery(case, "validate", target, expected=incarnation, cas=True, code=2)
    finally:
        offline.replace(blob)
    require(recovery(case, "validate", target, expected=incarnation, cas=True) == inactive,
            "restoring exact bytes did not restore validation")

    for suffix, sql in (
        ("admission", "UPDATE flow_native_v1.attempt SET placement_revision=2 WHERE task='producer'"),
        ("receipt", "UPDATE flow_native_v1.acceptance SET outcome='sha256:'||repeat('0',64) WHERE task='producer'"),
        ("retry", "UPDATE flow_native_v1.attempt SET retry_eligible_ms=retry_eligible_ms+1 WHERE state='retry_scheduled'"),
        ("codec", """
            ALTER TABLE flow_native_v1.preview_object_plan DISABLE TRIGGER protect_object_plan;
            UPDATE flow_native_v1.preview_object_plan SET digest='sha256:'||repeat('0',64);
            ALTER TABLE flow_native_v1.preview_object_plan ENABLE TRIGGER protect_object_plan;
        """),
        ("dispatched", f"UPDATE flow_native_v1.invocation SET state='ready', epoch=1 WHERE task='{CANCELLED}'"),
        ("cancelled_epoch", f"UPDATE flow_native_v1.invocation SET epoch=1 WHERE task='{CANCELLED}'"),
    ):
        crossed = "placed_crossed_" + suffix
        journey.sql("postgres", f"CREATE DATABASE {crossed} TEMPLATE {target}")
        journey.sql(crossed, sql)
        before = journey.snapshot(crossed)
        recovery(case, "validate", crossed, expected=incarnation, cas=True, code=2)
        require(journey.snapshot(crossed) == before, f"refused {suffix} proof changed the load")

    for db in (case.name, target):
        require(not case.source.exists() and not case.policy.exists(), "original source was still available")
        # Both stay passive here; ordinary_restore_activation.py covers
        # deliberate activation. A stale pin never activates.
        recovery(case, "activate", db, expected="stale", cas=True, code=2)
        report = journey.command("source-free retained outcomes", case.args("inspect"),
                                 cwd=case.cwd, env=journey.flow_env(db))
        require(json.loads(report) == completed and journey.snapshot(db) == snapshots[db]
                and identity(journey, db) == inactive, "copy or forbidden activation changed evidence")
    case.source.write_bytes(source)
    case.policy.write_bytes(policy)
    case.place(2)
    for db in (case.name, target):
        journey.command("inactive configured resume refused", case.args("resume"),
                        cwd=case.cwd, env=journey.flow_env(db), code=2)
        require(journey.snapshot(db) == snapshots[db], "forbidden resume changed the inactive history")
    require(blob.read_bytes() == original_bytes, "validation changed the original object")
    check_effects(case.cwd, {"producer": 1, "recover": 2, "consumer": 1})
    print("Passive offline load retained the original inactive authority, policies, retry, receipt and epoch-zero cancellation.")


def check_hold(case):
    case.place()
    case.refuse("run", "exchange did not complete safely")
    active = identity(case.journey, case.name)
    ack = case.journey.command(
        "hold the unresolved dispatch", [case.journey.flow, "cancel", "recover", "--postgres"],
        cwd=case.cwd, env=case.env,
    )
    check_ack(ack, "recover", "held")
    retained = case.native()
    recovery(case, "status", code=2)
    recovery(case, "deactivate", expected=active["incarnation"], code=2)
    require(case.native() == retained and identity(case.journey, case.name) == active,
            "settled-only recovery changed an unresolved hold")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    docker = shutil.which("docker")
    require(docker and sys.platform == "linux" and sys.implementation.name == "cpython"
            and wheel.suffix == ".whl" and not wheel.is_relative_to(ROOT),
            "use a compatible external wheel and cached Docker image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-json-copy-") as directory:
        root = Path(directory).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        journey = Journey(root, Path(docker).resolve())
        journey.install(wheel)
        with journey.server(args.image) as version:
            body = CLASSIFIED.replace("count == 2", "count == 1").replace("count <= 2", "count == 1")
            check_copy(Case(journey, "placed_passive_source", body, {"delay_ms": DELAY}))
            check_hold(Case(journey, "placed_unresolved", "    __import__('os')._exit(23)"))
    print(f"PASS installed passive configured PostgreSQL JSON validation (server_version_num={version}): {wheel}")


if __name__ == "__main__":
    main()
