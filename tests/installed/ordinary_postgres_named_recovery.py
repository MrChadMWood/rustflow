"""Stage PostgreSQL stock named JSON pairs and fanout as inactive engine copies.

A named pair or fanout with an artifact root is an execution-engine plan. Its
deployment is fenced (`flow restore deactivate`), dumped and loaded into a
dedicated database, and the loaded cut is validated (`flow restore
validate`): every accepted slot's stored bytes, selected or not, are verified
in the given store, and missing, corrupt or swapped bytes are named problems
that refuse activation. The older `recovery-*` verbs run the matching
`flow restore` verb. Unstarted work is a recoverable cut: its loaded copy
activates under a fresh incarnation and runs the work once there.
"""

import argparse
import json
import shutil
import tempfile
from pathlib import Path

from ordinary_linked_json import stage_source
from ordinary_named_fanout import blob, stored_sources
from ordinary_named_recovery import DAG, MANIFEST, SOURCE
from ordinary_recovery import copy_postgres
from ordinary_rerun import check_effects
from postgres_preview import DSN, Journey, require

STATUS = ("active", "incarnation", "namespace", "route", "version")


class Case:
    def __init__(self, pg, name, *, yaml=False, fanout=False):
        self.pg, self.name, self.fanout = pg, name, fanout
        self.cwd = pg.root / name
        self.cwd.mkdir()
        self.db = f"{name}_deployment"
        self.loaded = f"{name}_loaded"
        for db in (self.db, self.loaded):
            pg.sql("postgres", f"CREATE DATABASE {db}")
        implementation, decorated, manifest = (
            stored_sources(mixed=False) if fanout else (SOURCE, DAG, MANIFEST))
        self.source, self.manifest = self.cwd / "tasks.py", self.cwd / "dag.yaml"
        self.source.write_text(implementation if yaml else decorated, encoding="utf-8")
        self.manifest.write_text(manifest, encoding="utf-8")
        self.cas = self.cwd / "cas"
        self.cas.mkdir(mode=0o700)
        (self.cwd / "mode").write_text("ok", encoding="utf-8")
        authoring = [self.source, "--yaml", self.manifest] if yaml else [self.source]
        self.execution = [*authoring, "--artifact-root", self.cas]
        self.values = {"consumer": 42, "a_left": 17} if fanout else {"consumer": 42}

    def invoke(self, db, verb, *args, code=0, error=None, env=None):
        raw = self.pg.command(" ".join(verb), [self.pg.flow, *verb, "--postgres", *args],
                              cwd=self.cwd, env=env or self.pg.flow_env(db), code=code, error=error)
        if code == 2:
            require(not raw, f"{verb}: refusal exposed a report")
            return None
        return json.loads(raw)

    def restore(self, db, verb, expected=None, *, cas=False, code=0, error=None):
        args = [] if expected is None else ["--expect-incarnation", expected]
        if cas:
            args.extend(("--artifact-root", self.cas))
        report = self.invoke(db, ["restore", verb], *args, code=code, error=error)
        if report is not None:
            require(report["version"] == 1 and report["route"] == "engine"
                    and type(report["active"]) is bool, f"malformed restore report: {report}")
        return report

    def validate(self, db, expected, *, problems=False):
        report = self.restore(db, "validate", expected, cas=True, code=1 if problems else 0)
        require(bool(report["problems"]) == problems, f"{self.name}: validation found {report}")
        if problems:
            require(all("producer" in problem for problem in report["problems"]),
                    f"{self.name}: problems outside the producer: {report['problems']}")
            self.restore(db, "activate", expected, cas=True, code=2, error="RESTORE_REFERENCE")
        return report

    def completed(self, report):
        for name, value in self.values.items():
            task = report["tasks"][name]
            require(task["state"] == "succeeded" and task["value"] == value,
                    f"{self.name}: {name} did not succeed with {value}: {task}")


def status(report):
    return {key: report[key] for key in STATUS}


def check_unsettled(case):
    """Unstarted work is a recoverable cut: it runs once, in the loaded copy."""
    pg = case.pg
    submitted = case.invoke(case.db, ["run"], *case.execution, "--slots", "0")
    require(all(task["state"] in {"ready", "waiting"} for task in submitted["tasks"].values()),
            f"submission ran work: {submitted['tasks']}")
    active = case.restore(case.db, "status")
    old = active["incarnation"]
    inactive = {**active, "active": False}
    # Unfinished work in an active deployment is not a restore cut.
    case.restore(case.db, "validate", old, cas=True, code=2, error="RESTORE_ACTIVE")
    require(case.restore(case.db, "deactivate", old) == inactive, "unsettled cut was not fenced")
    copy_postgres(pg, case.db, case.loaded)
    require(case.restore(case.loaded, "status") == inactive, "dump/load changed the identity")
    require(status(case.validate(case.loaded, old)) == inactive, "unstarted cut did not validate")
    fresh = case.restore(case.loaded, "activate", old, cas=True)
    require(fresh["active"] and fresh["incarnation"] != old, f"no fresh incarnation: {fresh}")
    # The fenced source never dispatches; the loaded copy runs the work once.
    case.invoke(case.db, ["resume"], *case.execution, code=2)
    case.completed(case.invoke(case.loaded, ["resume"], *case.execution))
    check_effects(case.cwd, {"producer": 1, **{name: 1 for name in case.values}})


def check_copy(case):
    pg = case.pg
    completed = case.invoke(case.db, ["run"], *case.execution)
    case.completed(completed)
    effects = {name: 1 for name in completed["tasks"]}
    active = case.restore(case.db, "status")
    old = active["incarnation"]
    inactive = {**active, "active": False}
    # The older recovery verbs run the matching restore verb on an engine
    # deployment: the same report and the same refusals.
    before = pg.snapshot(case.db)
    require(case.invoke(case.db, ["recovery-status"]) == active, "older status differs")
    case.invoke(case.db, ["recovery-validate"], "--expect-incarnation", old,
                "--artifact-root", case.cas, code=2, error="RESTORE_ACTIVE")
    case.restore(case.db, "deactivate", "stale", code=2, error="ENGINE_RESTORE_INCARNATION")
    require(pg.snapshot(case.db) == before, "a refused verb wrote")
    require(case.invoke(case.db, ["recovery-deactivate"], "--expect-incarnation", old) == inactive,
            "the older verb did not deactivate")
    case.restore(case.db, "deactivate", old, code=2, error="ENGINE_REJECTED")
    copy_postgres(pg, case.db, case.loaded)
    # Stop access to the source database, independent of selecting the copy.
    pg.sql("postgres", f"ALTER DATABASE {case.db} ALLOW_CONNECTIONS false")
    require(case.restore(case.loaded, "status") == inactive, "dump/load changed the identity")
    case.restore(case.loaded, "validate", "stale", cas=True, code=2,
                 error="ENGINE_RESTORE_INCARNATION")
    # Without its store no stored slot is proven.
    require(case.restore(case.loaded, "validate", old, code=1)["problems"],
            "store-free validation proved stored slots")
    require(status(case.validate(case.loaded, old)) == inactive, "exact bytes did not validate")
    retained = pg.snapshot(case.loaded)

    outputs = completed["tasks"]["producer"]["outputs"]
    paths = {}
    for slot, output in outputs.items():
        require(output["representation"] == "external", f"{slot} is not a store object: {output}")
        paths[slot] = blob(case.cas, output)
    require(paths.keys() == {"left", "right"}, f"wrong slots: {list(paths)}")
    for slot, path in paths.items():
        exact = path.read_bytes()
        sibling = next(p.read_bytes() for name, p in paths.items() if name != slot)
        backup = case.cwd / "object-backup"
        path.rename(backup)
        try:
            # Missing, corrupt (same length) and a sibling's valid bytes are
            # each damage of the accepted producer, selected slot or not.
            for damage in (None, bytes([exact[0] ^ 1]) + exact[1:], sibling):
                if damage is not None:
                    path.write_bytes(damage)
                    path.chmod(0o400)
                case.validate(case.loaded, old, problems=True)
                require(pg.snapshot(case.loaded) == retained, "refused activation wrote")
                if damage is not None:
                    path.unlink()
        finally:
            backup.replace(path)
    require(status(case.validate(case.loaded, old)) == inactive, "returned bytes did not validate")

    # Store-free, source-free, read-only passive inspection.
    files = {path: path.read_bytes() for path in (case.source, case.manifest)}
    for path in files:
        path.unlink()
    case.cas.rename(case.cas.with_name("cas-offline"))
    reader = f"{case.name}_reader"
    pg.sql(case.loaded, f"""
        CREATE ROLE {reader} LOGIN;
        GRANT USAGE ON SCHEMA flow_native_v2 TO {reader};
        GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v2 TO {reader};
    """)
    env = pg.flow_env(case.loaded)
    env[DSN] = env[DSN].replace("user=postgres", f"user={reader}")
    run = ["--run-id", completed["run"]]
    require(case.invoke(case.loaded, ["inspect"], *run, env=env) == completed,
            "passive inspection changed published results")
    require(case.invoke(case.loaded, ["recovery-status"], env=env) == inactive,
            "passive status changed the identity")
    out = pg.command(
        "SDK passive inspect",
        [pg.flow.with_name("python"), "-I", "-c",
         "import json, sys; from flow_sdk.local import inspect_run; "
         "print(json.dumps(inspect_run(sys.argv[1], postgres=True)))", completed["run"]],
        cwd=case.cwd, env=env,
    )
    require(json.loads(out) == completed, "SDK passive inspection differs")
    case.cas.with_name("cas-offline").rename(case.cas)
    for path, raw in files.items():
        path.write_bytes(raw)

    # The copy stays passive here (ordinary_restore_activation.py covers its
    # activation). A stale pin never activates; resuming the settled run on
    # the inactive copy dispatches nothing and reports its retained outcome.
    case.restore(case.loaded, "activate", "stale", cas=True, code=2,
                 error="ENGINE_RESTORE_INCARNATION")
    require(case.invoke(case.loaded, ["resume"], *case.execution, *run) == completed,
            "a settled inactive resume changed the outcome")
    require(pg.snapshot(case.loaded) == retained, "passive operations changed history")
    check_effects(case.cwd, effects)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, nargs="?")
    parser.add_argument("--source-native", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    args = parser.parse_args()
    if (args.wheel is None) == (args.source_native is None):
        parser.error("provide a wheel or a source-built executable")
    docker = shutil.which("docker")
    if docker is None:
        parser.error("PostgreSQL fixture requires Docker and a cached image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-named-recovery-") as scratch:
        journey = Journey(Path(scratch), docker)
        if args.wheel:
            journey.install(args.wheel.resolve(strict=True))
        else:
            stage_source(journey.root, args.source_native.resolve(strict=True), journey.env)
        with journey.server(args.image):
            check_unsettled(Case(journey, "named_unsettled"))
            check_unsettled(Case(journey, "fanout_unsettled", fanout=True))
            check_copy(Case(journey, "named_settled", yaml=True))
            check_copy(Case(journey, "named_python"))
            check_copy(Case(journey, "fanout_settled", fanout=True))
    print("PASS passive PostgreSQL stock named JSON copy under its inactive engine identity")


if __name__ == "__main__":
    main()
