"""Validate an offline dump/load of a settled PostgreSQL linked JSON run on the engine.

The parent run and its linked run share one execution-engine deployment. It
is fenced (`flow restore deactivate`), dumped and loaded, and the loaded cut
is validated (`flow restore validate`): every retained value, bound or not,
is verified in the store, and damaged link, binding, receipt or output rows
are named problems that refuse activation. The loaded copy then activates
under a fresh incarnation with nothing left to run.
"""

import argparse
import json
import shutil
import tempfile
from pathlib import Path

from ordinary_linked_json import blob, corrupt, encoded, stage_source
from recovery_support import SDK_VALIDATE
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


PROBLEMS = {
    # Each fixture change in a copy of the loaded cut, and the problem that
    # validation names (activation is refused while there is one).
    "link": ("DELETE FROM flow_native_v2.run_link WHERE run = 'target'",
             "target/a: succeeded without an accepted success"),
    "parent": ("UPDATE flow_native_v2.run_link SET parent = 'missing' WHERE run = 'target'",
               "run target: linked parent missing missing"),
    "binding": ("UPDATE flow_native_v2.binding SET commit_id = (SELECT commit_id FROM "
                "flow_native_v2.attempt WHERE run = 'parent' AND task = 'gate') "
                "WHERE run = 'target' AND task = 'a'",
                "target/a: binding row disagrees with the link decision"),
    "receipt": ("UPDATE flow_native_v2.attempt SET status = 'failed' "
                "WHERE run = 'target' AND task = 'b'",
                "target/b: succeeded without an accepted success"),
    "outputs": ("DELETE FROM flow_native_v2.output WHERE commit_id = (SELECT commit_id FROM "
                "flow_native_v2.attempt WHERE run = 'target' AND task = 'b' AND status = 'succeeded')",
                "target/b: outputs of"),
}


def check_case(pg, *, repair):
    label = "repair" if repair else "plain"
    cwd = pg.root / label
    cwd.mkdir()
    deployment, loaded = (f"{label}_{part}" for part in ("deployment", "loaded"))
    for db in (deployment, loaded):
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
    plan = edit if repair else source
    number = cwd / "number"
    number.write_text("17")
    storage = ["--artifact-root", cas]

    def invoke(db, command, *args, code=0, error=None):
        raw = pg.command(" ".join(command), [pg.flow, *command, "--postgres", *args], cwd=cwd,
                         env=pg.flow_env(db), code=code, error=error)
        if code == 2:
            require(not raw, "refused operation returned an acknowledgement")
            return None
        return json.loads(raw)

    def restore(db, verb, *, expected=None, bytes_required=False, code=0, error=None):
        args = [] if expected is None else ["--expect-incarnation", expected]
        if bytes_required:
            args.extend(storage)
        return invoke(db, ["restore", verb], *args, code=code, error=error)

    def status(report):
        return {key: report[key] for key in ("active", "incarnation", "namespace", "route", "version")}

    def problems(db, *, expected):
        report = restore(db, "validate", expected=expected, bytes_required=True, code=1)
        require(report["problems"], "validation found no problem")
        restore(db, "activate", expected=expected, bytes_required=True, code=2,
                error="RESTORE_REFERENCE")
        return report["problems"]

    initial = invoke(deployment, ["run"], source, *storage, "--run-id", "parent",
                     code=1 if repair else 0)
    initial_tasks = initial["tasks"]
    if repair:
        require(initial_tasks["b"]["state"] == "failed"
                and initial_tasks["c"]["state"] == "upstream_failed",
                "fixture did not start with a failed B")
    retained = initial_tasks["a"]["outputs"]["return"]
    retained_data = blob(cas, retained)
    require(initial_tasks["gate"]["outputs"]["return"]["representation"] == "inline",
            "the control-only value is held in the deployment")
    active = restore(deployment, "status")
    incarnation = active["incarnation"]
    restore(deployment, "deactivate", expected="stale", code=2, error="ENGINE_RESTORE_INCARNATION")
    number.write_text("23")
    selection = [plan, *storage, "--parent", "parent", "--from", "b", "--downstream"]
    if not repair:
        # A child that exits during its attempt is a definitive failure of
        # that attempt: a linked run never turns it into a success receipt.
        lose = cwd / "lose-c"
        lose.touch()
        held = invoke(deployment, ["rerun"], *selection, "--run-id", "held", code=1)["report"]
        lose.unlink()
        require(held["tasks"]["c"]["state"] == "failed"
                and held["tasks"]["c"]["failure_class"] == "child_protocol"
                and held["tasks"]["b"]["state"] == "succeeded",
                f"a lost child became a receipt: {held['tasks']}")

    invoke(deployment, ["rerun"], *selection, "--run-id", "target", "--slots", "0")
    partial = invoke(deployment, ["resume"], plan, *storage, "--run-id", "target",
                     "--max-attempts", "1", code=1)
    require(partial["tasks"]["c"]["state"] == "ready", "expected a ready C after accepting B")
    pending = pg.snapshot(deployment)
    # Unfinished work in an active deployment is not a restore cut.
    restore(deployment, "validate", expected=incarnation, bytes_required=True, code=2,
            error="RESTORE_ACTIVE")
    require(pg.snapshot(deployment) == pending, "refused restore changed unfinished work")
    require(invoke(deployment, ["inspect"], "--run-id", "parent") == initial,
            "selection changed the parent run")

    if not repair:
        (cwd / "fail-c").touch()
    settled = invoke(deployment, ["resume"], plan, *storage, "--run-id", "target",
                     code=0 if repair else 1)
    require(settled["tasks"]["b"] == partial["tasks"]["b"], "continuation replaced B")
    result = settled["tasks"]["c"]
    require(result["state"] == ("succeeded" if repair else "failed"), "wrong terminal C")
    require(encoded(settled["tasks"]["b"], {"origin": "original DATA", "value": 23}),
            "target B did not reuse original A")
    if repair:
        require(encoded(result, {"accepted": 23}), "C did not consume repaired B")
    source.unlink()
    if repair:
        edit.unlink()
    effects = (cwd / "effects").read_bytes()
    restore(deployment, "deactivate", expected="wrong-incarnation", code=2,
            error="ENGINE_RESTORE_INCARNATION")
    inactive = {**active, "active": False}
    offsite = cwd / "cas-offline"
    cas.rename(offsite)
    require(restore(deployment, "status") == active, "wrong settled authority")
    require(restore(deployment, "deactivate", expected=incarnation) == inactive,
            "wrong inactive authority")
    # A second deactivation is refused: the deployment is already inactive.
    restore(deployment, "deactivate", expected=incarnation, code=2, error="ENGINE_REJECTED")
    offsite.rename(cas)
    inactive_cut = pg.snapshot(deployment)

    copy_postgres(pg, deployment, loaded)
    require(restore(loaded, "status") == inactive, "dump/load changed the original cut")
    for run, report in (("parent", initial), ("target", settled)):
        require(invoke(loaded, ["inspect"], "--run-id", run) == report,
                "source-free inspection lost settled results")
    restore(loaded, "validate", expected="wrong-incarnation", bytes_required=True, code=2,
            error="ENGINE_RESTORE_INCARNATION")
    # Without its store no stored value is proven.
    unproven = restore(loaded, "validate", expected=incarnation, code=1)["problems"]
    require(any("parent/a" in problem for problem in unproven), f"wrong problems: {unproven}")
    require(status(restore(loaded, "validate", expected=incarnation, bytes_required=True)) == inactive,
            "exact retained bytes did not validate")

    reader = f"{label}_reader"
    pg.sql(loaded, f"""
        CREATE ROLE {reader} LOGIN;
        GRANT USAGE ON SCHEMA flow_native_v2 TO {reader};
        GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v2 TO {reader};
    """)
    env = pg.flow_env(loaded)
    env[DSN] = env[DSN].replace("user=postgres", f"user={reader}")
    before = {db: pg.snapshot(db) for db in (deployment, loaded)}
    sdk = [pg.flow.with_name("python"), "-I", "-c", SDK_VALIDATE, incarnation, cas]
    require(status(json.loads(pg.command("SDK validation with a read-only role", sdk, cwd=cwd,
                                         env=env))) == inactive,
            "SDK validation lost the original identity")
    exact = retained_data.read_bytes()
    corrupt(retained_data, exact)
    damaged = problems(loaded, expected=incarnation)
    require(any("parent/a" in problem for problem in damaged)
            and any("target/a" in problem for problem in damaged),
            f"corrupt A was not named in the parent and its binding: {damaged}")
    retained_data.unlink()
    require(problems(loaded, expected=incarnation) == damaged, "missing A was not named")
    retained_data.write_bytes(exact)
    retained_data.chmod(0o400)
    require(status(restore(loaded, "validate", expected=incarnation, bytes_required=True)) == inactive,
            "returning exact bytes did not restore validation")
    require(all(pg.snapshot(db) == before[db] for db in before)
            and (cwd / "effects").read_bytes() == effects, "validation changed evidence")

    for fault, (change, problem) in PROBLEMS.items():
        if repair and fault != "link":
            continue
        broken = f"damaged_{label}_{fault}"
        pg.sql("postgres", f"CREATE DATABASE {broken} TEMPLATE {loaded}")
        # Retained rows are append-only; a superuser bypasses the triggers.
        pg.sql(broken, f"SET session_replication_role = replica; {change}")
        snapshot = pg.snapshot(broken)
        found = problems(broken, expected=incarnation)
        require(any(item.startswith(problem) for item in found),
                f"{fault}: validation named {found}")
        require(pg.snapshot(broken) == snapshot, f"refusing {fault} changed the offline cut")

    # The loaded copy activates under a fresh incarnation, with nothing to run.
    source.write_text(original)
    if repair:
        edit.write_text(SOURCE)
    fresh = restore(loaded, "activate", expected=incarnation, bytes_required=True)
    require(fresh["active"] and fresh["incarnation"] != incarnation and fresh["recovered"] == [],
            f"activation did not install a fresh incarnation: {fresh}")
    require(invoke(loaded, ["resume"], plan, *storage, "--run-id", "target",
                   code=0 if repair else 1) == settled,
            "a settled linked run changed after activation")
    require(pg.snapshot(deployment) == inactive_cut
            and (cwd / "effects").read_bytes() == effects, "activation ran work or changed the source")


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
