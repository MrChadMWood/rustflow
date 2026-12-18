"""Validate an offline dump/load of settled dedicated PostgreSQL linked JSON."""

import argparse
import json
import shutil
import tempfile
from pathlib import Path

from ordinary_cancel import check_ack
from ordinary_linked_json import blob, corrupt, stage_source
from ordinary_postgres_placed_json_recovery import SDK_VALIDATE, identity, retained_rows
from ordinary_recovery import copy_postgres
from postgres_preview import DSN, ROOT, Journey, require
from preview_matrix import POSTGRES_IMAGE

SOURCE = '''\
from pathlib import Path
from flow_sdk.local import task

def record(name):
    with Path("effects").open("a") as effect:
        effect.write(name + "\\n")

@task(output_codec="json")
def a():
    record("a")
    return {"origin": "original DATA", "padding": "x" * 300000}

@task(output_codec="json")
def gate():
    record("gate")
    return {"origin": "control only"}

@task(inputs={"upstream": "a"}, output_codec="json")
def b(upstream):
    record("b")
    return {"origin": upstream["origin"], "value": int(Path("number").read_text())}

@task(inputs={"upstream": "b"}, after=["gate"], output_codec="json")
def c(upstream):
    if Path("lose-c").exists():
        __import__("os")._exit(23)
    record("c")
    if Path("fail-c").exists():
        raise ValueError("settled leaf failure")
    return {"accepted": upstream["value"]}
'''


def check_case(pg, *, repair):
    label = "repair" if repair else "plain"
    cwd = pg.root / label
    cwd.mkdir()
    parent, target, loaded = (f"{label}_{part}" for part in ("parent", "target", "loaded"))
    for db in (parent, target, loaded):
        pg.sql("postgres", f"CREATE DATABASE {db}")
    source, edit, cas = (cwd / name for name in ("dag.py", "fixed.py", "cas"))
    cas.mkdir(mode=0o700)
    original = SOURCE
    if repair:
        original = SOURCE.replace(
            '    return {"origin": upstream["origin"], "value": int(Path("number").read_text())}',
            '    raise ValueError("original B fails")',
        )
        edit.write_text(SOURCE)
    source.write_text(original)
    number = cwd / "number"
    number.write_text("17")
    storage = ["--artifact-root", cas]
    repair_args = ["--repair-source", edit] if repair else []

    def invoke(db, command, *args, code=0, error=None):
        raw = pg.command(command, [pg.flow, command, "--postgres", *args], cwd=cwd,
                         env=pg.flow_env(db), code=code, error=error)
        if code == 2:
            require(not raw, "refused operation returned an acknowledgement")
            return None
        return json.loads(raw)

    def recover(db, action, *, expected=None, bytes_required=False, code=0):
        args = [] if expected is None else ["--expect-incarnation", expected]
        if bytes_required:
            args.extend(storage)
        return invoke(db, f"recovery-{action}", *args, code=code)

    def cut(db):
        return (retained_rows(pg, db),
                pg.sql(db, "SELECT encode(plan, 'hex') FROM flow_native_v1.preview_rerun_link").strip())

    initial = invoke(parent, "run", source, *storage, code=1 if repair else 0)
    initial_tasks = initial["tasks"]
    if repair:
        require(initial_tasks["b"]["status"] == "failed" and initial_tasks["c"]["status"] == "blocked",
                "fixture did not start with a failed B")
    retained_data = blob(cas, initial_tasks["a"]["object"]["artifact"])
    control = blob(cas, initial_tasks["gate"]["object"]["artifact"])
    parent_cut = pg.snapshot(parent)
    # The unlinked parent is a managed JSON cut with a recovery route
    # (ordinary_restore_activation.py); it stays active for the rerun here.
    require(recover(parent, "status") == identity(pg, parent), "parent status changed authority")
    recover(parent, "deactivate", expected="stale", code=2)
    number.write_text("23")
    selection = [source, *storage, "--task", "b", "--include-downstream"]
    if repair:
        selection.extend(["--repair-task", "b", *repair_args])
    else:
        # A genuinely unresolved linked dispatch must not be turned into
        # a settled receipt by the recovery operator, before or after cancel.
        held = "plain_held"
        pg.sql("postgres", f"CREATE DATABASE {held}")
        lose = cwd / "lose-c"
        lose.touch()
        invoke(parent, "rerun", *selection, "--target-database", held, code=2,
               error="exchange did not complete safely")
        lose.unlink()
        active_held = identity(pg, held)
        before = pg.snapshot(held)
        recover(held, "deactivate", expected=active_held["incarnation"], code=2)
        require(pg.snapshot(held) == before, "recovery changed an unresolved dispatch")
        check_ack(json.dumps(invoke(held, "cancel", "c")), "c", "held")
        before = pg.snapshot(held)
        recover(held, "status", code=2)
        recover(held, "deactivate", expected=active_held["incarnation"], code=2)
        require(pg.snapshot(held) == before, "recovery changed the held cut")

    partial = invoke(parent, "rerun", *selection, "--target-database", target, "--max-attempts", "1", code=1)
    require(partial["tasks"]["c"] == {"status": "pending"}, "expected pending C after accepting B")
    active = identity(pg, target)
    incarnation = active["incarnation"]
    pending = pg.snapshot(target)
    recover(target, "status", code=2)
    recover(target, "deactivate", expected=incarnation, code=2)
    require(pg.snapshot(target) == pending, "recovery changed unfinished work")

    require(pg.snapshot(parent) == parent_cut, "selection changed the parent")
    pg.sql("postgres", f"ALTER DATABASE {parent} WITH ALLOW_CONNECTIONS false")
    if not repair:
        (cwd / "fail-c").touch()
    settled = invoke(target, "resume-linked", source, *storage, *repair_args, code=0 if repair else 1)
    require(settled["tasks"]["b"] == partial["tasks"]["b"], "continuation replaced B")
    result = settled["tasks"]["c"]
    require(result["status"] == ("succeeded" if repair else "failed"), "wrong terminal C")
    target_data = [blob(cas, settled["tasks"]["b"]["object"]["artifact"])]
    require(json.loads(target_data[0].read_bytes()) == {"origin": "original DATA", "value": 23},
            "target B did not reuse original A")
    if repair:
        target_data.append(blob(cas, result["object"]["artifact"]))
        require(json.loads(target_data[1].read_bytes()) == {"accepted": 23}, "C did not consume repaired B")

    receipts = cut(target)
    require(control != retained_data and control not in target_data, "fixture needs a distinct control object")
    control.unlink()
    if not repair:
        old_b = blob(cas, initial_tasks["b"]["object"]["artifact"])
        require(old_b != target_data[0], "fixture needs distinct superseded B bytes")
        old_b.unlink()
    source.unlink()
    if repair:
        edit.unlink()
    effects = (cwd / "effects").read_bytes()
    recover(target, "validate", expected=incarnation, bytes_required=True, code=2)
    recover(target, "deactivate", expected="wrong-incarnation", code=2)
    inactive = {**active, "active": False}
    offsite = cwd / "cas-offline"
    cas.rename(offsite)
    require(recover(target, "status") == active, "wrong settled authority")
    require(recover(target, "deactivate", expected=incarnation) == inactive
            and recover(target, "deactivate", expected=incarnation) == inactive, "wrong inactive authority")
    offsite.rename(cas)
    inactive_cut = cut(target)
    receipts[0]["deployment"][0]["active"] = False
    require(inactive_cut == receipts, "deactivation changed retained receipts or pins")

    copy_postgres(pg, target, loaded)
    require(cut(loaded) == inactive_cut and recover(loaded, "status") == inactive,
            "dump/load changed the original cut")
    require(invoke(loaded, "inspect") == settled, "source-free inspection lost settled results")
    recover(loaded, "validate", expected="wrong-incarnation", bytes_required=True, code=2)
    recover(loaded, "validate", expected=incarnation, code=2)
    require(recover(loaded, "validate", expected=incarnation, bytes_required=True) == inactive,
            "exact DATA and target bytes did not validate without control or superseded objects")

    reader = f"{label}_reader"
    pg.sql(loaded, f"""
        CREATE ROLE {reader} LOGIN;
        GRANT USAGE ON SCHEMA flow_native_v1 TO {reader};
        GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO {reader};
    """)
    env = pg.flow_env(loaded)
    env[DSN] = env[DSN].replace("user=postgres", f"user={reader}")
    before = {db: pg.snapshot(db) for db in (target, loaded)}
    sdk = [pg.flow.with_name("python"), "-I", "-c", SDK_VALIDATE, incarnation, cas]
    require(json.loads(pg.command("SDK validation with a read-only role", sdk, cwd=cwd, env=env)) == inactive,
            "SDK validation lost the original identity")
    for path in (retained_data, *target_data):
        exact = path.read_bytes()
        corrupt(path, exact)
        recover(loaded, "validate", expected=incarnation, bytes_required=True, code=2)
        path.unlink()
        recover(loaded, "validate", expected=incarnation, bytes_required=True, code=2)
        path.write_bytes(exact)
        path.chmod(0o400)
    require(recover(loaded, "validate", expected=incarnation, bytes_required=True) == inactive,
            "returning exact bytes did not restore validation")

    for db in (target, loaded):
        recover(db, "activate", expected=incarnation, bytes_required=True, code=2)
    source.write_text(original)
    if repair:
        edit.write_text(SOURCE)
    invoke(loaded, "resume-linked", source, *storage, *repair_args, code=2)
    require(all(pg.snapshot(db) == before[db] for db in before)
            and (cwd / "effects").read_bytes() == effects, "validation or refused resume changed evidence")

    if repair:
        return
    link = json.loads(bytes.fromhex(inactive_cut[1]))
    link["supplied_inputs"]["parent_receipts"]["a"]["fence"]["deployment"]["incarnation"] = incarnation
    crossed = json.dumps(link, separators=(",", ":")).encode().hex()
    changes = {
        "link": "DELETE FROM flow_native_v1.preview_rerun_link",
        "parent": f"UPDATE flow_native_v1.preview_rerun_link SET plan = decode('{crossed}', 'hex')",
        "object_plan": """ALTER TABLE flow_native_v1.preview_object_plan DISABLE TRIGGER protect_object_plan;
                          DELETE FROM flow_native_v1.preview_object_plan;
                          ALTER TABLE flow_native_v1.preview_object_plan ENABLE TRIGGER protect_object_plan""",
        "receipt": """DELETE FROM flow_native_v1.outcome_outbox WHERE commit_id IN (
                          SELECT commit_id FROM flow_native_v1.acceptance WHERE task = 'b');
                      DELETE FROM flow_native_v1.acceptance WHERE task = 'b'""",
        "causal_gap": """UPDATE flow_native_v1.acceptance
                         SET succeeded = false, bundled = false, bundle = NULL,
                             outcome = (SELECT outcome FROM flow_native_v1.acceptance WHERE task = 'c')
                         WHERE task = 'b'""",
        "bundle": "UPDATE flow_native_v1.acceptance SET bundle = decode('00', 'hex') WHERE task = 'b'",
        "authority": """INSERT INTO flow_native_v1.deployment_incarnation VALUES ('crossed');
                        UPDATE flow_native_v1.worker SET deployment = 'crossed'""",
        # Even a damaged archive enrollment marker must fence generic recovery.
        "archive": "CREATE TABLE flow_native_v1.history_local_archive (singleton boolean)",
    }
    for fault, change in changes.items():
        damaged = f"damaged_{fault}"
        pg.sql("postgres", f"CREATE DATABASE {damaged} TEMPLATE {loaded}")
        pg.sql(damaged, change)
        snapshot = pg.snapshot(damaged)
        recover(damaged, "validate", expected=incarnation, bytes_required=True, code=2)
        require(pg.snapshot(damaged) == snapshot, f"refusing {fault} changed the offline cut")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, nargs="?")
    parser.add_argument("--source-native", type=Path)
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    args = parser.parse_args()
    if (args.wheel is None) == (args.source_native is None):
        parser.error("provide a wheel or a source-built executable")
    package = (args.wheel or args.source_native).resolve(strict=True)
    docker = shutil.which("docker")
    require(docker and not package.is_relative_to(ROOT) and (not args.wheel or package.suffix == ".whl"),
            "use an external artifact and cached PostgreSQL image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-link-copy-") as directory:
        pg = Journey(Path(directory).resolve(), Path(docker).resolve())
        if args.wheel:
            pg.install(package)
        else:
            stage_source(pg.root, package, pg.env)
        with pg.server(args.image) as version:
            check_case(pg, repair=False)
            check_case(pg, repair=True)
    print(f"PASS passive PostgreSQL linked JSON recovery with and without body repair ({version}): {package}")


if __name__ == "__main__":
    main()
