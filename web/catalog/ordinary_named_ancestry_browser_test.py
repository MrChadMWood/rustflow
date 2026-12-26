"""Read exact named-output ancestry of engine runs and browse it over static GETs.

Usage: CATALOG_BROWSER_PYTHON -B web/catalog/ordinary_named_ancestry_browser_test.py WHEEL
       [--postgres] [--linked | --inactive-linked | --passive-copy]

The exact wheel runs named producer/consumer pairs and fanouts (Python and
YAML, JSON and mixed codecs) on the execution engine, in SQLite files or
dedicated PostgreSQL 16.4 databases. For each accepted consumer,
`rflow catalog upstream` returns its exact supplied DATA ancestry: the
accepted producer and consumer outcomes and the producer slot each edge
reads, computed here independently from the engine's own rows. `--linked`
adds a linked rerun of the consumer, whose reused producer names the run it
is bound from; `--inactive-linked` reads it from a deactivated deployment (on
SQLite, its `rflow restore copy`); `--passive-copy` reads a deactivated
PostgreSQL deployment through a SELECT-only reader. `rflow catalog
export-workspace` (or `export-workspace-postgres`) seals every deployment
into one rustflow.read/2 generation; with the sources, stores and server
offline, Chromium on a plain GET-only server opens each run and each
consumer's named inputs.
"""

import argparse
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "tests" / "installed"))
sys.path.insert(0, str(HERE.parent / "app" / "tests"))
import browser_test  # noqa: E402
from local_preview import ROOT, require  # noqa: E402
from ordinary_named_fanout import fanout_sources  # noqa: E402
from ordinary_named_outputs import authoring_sources  # noqa: E402
from ordinary_named_upstream import expected_ancestry  # noqa: E402
from ordinary_rerun import EngineStore, check_effects, engine_rerun, install  # noqa: E402
from postgres_preview import Journey  # noqa: E402
from preview_matrix import POSTGRES_IMAGE  # noqa: E402
from read_model import Export  # noqa: E402

READER = "stopped_ancestry_reader"
PARENT = "parent"
LINKED = "linked"
# Each consumer and the producer slot it reads.
CONSUMERS = {"consumer": ("value", "right"), "a_left": ("label", "left")}


class Case:
    """One engine deployment holding one named DAG."""

    def __init__(self, root, flow, env, name, *, yaml, fanout, mixed=False, postgres=None):
        self.name, self.yaml, self.fanout, self.mixed = name, yaml, fanout, mixed
        self.cwd = root / name
        self.cwd.mkdir(mode=0o700)
        self.flow = flow
        self.cas = self.cwd / "cas"
        self.cas.mkdir(mode=0o700)
        self.store = EngineStore(self.cwd, env, postgres=postgres, name=name,
                                 path=self.cwd / "run.sqlite")
        sources = fanout_sources if fanout else authoring_sources
        implementation, decorated, manifest = sources(mixed=mixed)
        self.source = self.cwd / "tasks.py"
        self.source.write_text(implementation if yaml else decorated, encoding="utf-8")
        self.manifest = self.cwd / "dag.yaml" if yaml else None
        if yaml:
            self.manifest.write_text(manifest, encoding="utf-8")
        self.authoring = [self.source, *(["--yaml", self.manifest] if yaml else [])]
        self.trust = ["--trust-codecs"] if mixed else []
        self.consumers = [task for task in CONSUMERS if fanout or task == "consumer"]
        self.runs = [PARENT]

    def invoke(self, label, *args, code=0, error=None):
        out = self.store.invoke(label, [self.flow, *args], code=code, error=error)
        if code == 2:
            require(not out, f"{label} emitted a partial result")
            return None
        return json.loads(out)

    def execute(self, *, linked):
        storage = [*self.store.storage, "--artifact-root", self.cas, *self.trust]
        (self.cwd / "mode").write_text("ok", encoding="utf-8")
        self.invoke("accept the producer only", "run", *self.authoring, *storage,
                    "--run-id", PARENT, "--max-attempts", "1", code=1)
        (self.cwd / "mode").unlink()  # An accidental producer repeat now fails.
        report = self.invoke("resume the named consumers", "resume", *self.authoring, *storage,
                             "--run-id", PARENT, "--workers", "2")
        require(report["state"] == "succeeded", f"{self.name}: named run did not finish")
        if linked:
            reply = json.loads(self.store.invoke("linked consumer rerun", [
                *engine_rerun(self.flow, self.source, self.store, "consumer", parent=PARENT,
                              yaml=self.manifest),
                "--artifact-root", self.cas, "--run-id", LINKED,
            ]))
            require(reply["report"]["state"] == "succeeded", f"{self.name}: linked rerun failed")
            self.runs.append(LINKED)
        effects = {"producer": 1, "consumer": len(self.runs)}
        if self.fanout:
            effects["a_left"] = 1
        check_effects(self.cwd, effects)

    def deactivate(self):
        status = self.invoke("deployment authority", "restore", "status", *self.store.storage)
        inactive = self.invoke("deactivate the settled deployment", "restore", "deactivate",
                               *self.store.storage, "--expect-incarnation", status["incarnation"])
        require(inactive == {**status, "active": False}, "deployment was not fenced")
        return status["incarnation"]

    def copy(self, incarnation):
        """A passive SQLite copy of the inactive deployment; reads use it."""
        target = self.cwd / "copy.sqlite"
        self.invoke("passive copy", "restore", "copy", *self.store.storage, "--target-db", target,
                    "--expect-incarnation", incarnation)
        target.chmod(0o600)
        self.store = EngineStore(self.cwd, self.store.env, path=target)

    def ancestry(self):
        """Every consumer's exact ancestry in every run, read source- and
        store-free, against the expectation from the engine's rows."""
        target = ["--postgres"] if self.store.postgres else [self.store.db]
        before = self.store.snapshot()
        traces = []
        for run in self.runs:
            for task in self.consumers:
                if run == LINKED and task != "consumer":
                    continue  # Bound, not re-executed: no attempt of its own.
                [(attempt,)] = self.store.rows(
                    "attempt", "acceptance", "run = ? AND task = ? AND status = 'succeeded'",
                    run, task)
                expected = expected_ancestry(self.store, run, task)
                trace = self.invoke(f"{run}/{task} ancestry", "catalog", "upstream", *target,
                                    task, attempt)
                require(trace == expected, f"{self.name} {run}/{task}: ancestry {trace}")
                traces.append((run, task, trace["ancestry"]))
                # Another task's attempt is not this task's ancestry.
                self.invoke("crossed attempt", "catalog", "upstream", *target, "producer", attempt,
                            code=2, error="ORDINARY_ANCESTRY_UNAVAILABLE")
        require(self.store.snapshot() == before, f"{self.name}: ancestry read wrote the deployment")
        return traces

    def offline(self):
        for path in (self.source, self.manifest):
            if path is not None:
                path.unlink()
        self.cas.rename(self.cwd / "cas-offline")


def build(root, flow, env, *, linked, postgres=None):
    if linked:
        shapes = [(f"linked_{'yaml' if yaml else 'python'}", yaml, True, False)
                  for yaml in (False, True)]
    elif postgres:
        shapes = [(f"{kind}_{'yaml' if yaml else 'python'}", yaml, kind == "fanout", False)
                  for kind in ("pair", "fanout") for yaml in (False, True)]
    else:
        shapes = [("pair_python", False, False, False), ("fanout_yaml", True, True, False),
                  ("mixed_fanout_python", False, True, True), ("mixed_pair_yaml", True, False, True)]
    cases = []
    for name, yaml, fanout, mixed in shapes:
        case = Case(root, flow, env, name, yaml=yaml, fanout=fanout, mixed=mixed, postgres=postgres)
        case.execute(linked=linked)
        cases.append(case)
    return cases


def check_export(catalog, reply, cases):
    """The sealed generation holds every run, its tasks' states and each
    consumer's named DATA input."""
    ex = Export(catalog)
    require(ex.root["generation"] == reply["generation"], "head names another generation")
    cuts = {source["deployment"]["id"]: source for source in ex.data["cut"]["sources"]}
    runs = {(run["deployment"]["id"], run["id"]): run for run in ex.collection("runs")}
    for case in cases:
        [(incarnation,)] = case.store.rows("incarnation", "deployment")
        require(cuts[incarnation]["input_route"] == "ordinary_inputs", f"{case.name}: wrong input route")
        for run in case.runs:
            exported = runs[(incarnation, run)]
            require(exported["status"] == "succeeded", f"{case.name}/{run}: {exported['status']}")
            tasks = {i["task"]: i for i in ex.related(exported, "invocations")}
            require(sorted(tasks) == sorted(["producer", *case.consumers])
                    and all(i["status"] == "succeeded" for i in tasks.values()),
                    f"{case.name}/{run}: wrong exported tasks")
            for task in case.consumers:
                parameter, _ = CONSUMERS[task]
                node = ex.get("invocations", {"type": "invocation", "deployment": incarnation,
                                              "run": run, "revision": tasks[task]["revision"],
                                              "task": task})
                edges = [(e["from"]["task"], e["evidence"]["parameter"]) for e in ex.related(node, "inputs")]
                if run == LINKED:
                    # The linked run binds its producer: the reused success
                    # has no attempt here and its lineage is `catalog upstream`'s.
                    require(edges == [] and tasks["producer"].get("accepted_attempt") is None,
                            f"{case.name}/{run}/{task}: bound producer has run lineage: {edges}")
                else:
                    require(edges == [("producer", parameter)], f"{case.name}/{task}: inputs {edges}")
    return ex


def export_sqlite(root, flow, env, cases):
    host = root / "http"
    catalog = host / "catalog"
    catalog.mkdir(parents=True, mode=0o700)
    out = cases[0].store.invoke("export the workspace", [
        flow, "catalog", "export-workspace", catalog, *(case.store.db for case in cases)])
    return catalog, json.loads(out)


def provision_reader(pg, cases):
    """A SELECT-only login on a socket private to the fixture operator."""
    uid = pg.root.stat().st_uid
    pg.socket.chmod(0o700)
    pg.command("privatize fixture socket", [
        *pg.docker, "exec", pg.name, "sh", "-ec",
        f"chown {uid} /run/rustflow/.s.PGSQL.5432 && chmod 0700 /run/rustflow/.s.PGSQL.5432",
    ])
    pg.sql("postgres", f"CREATE ROLE {READER} LOGIN")
    for case in cases:
        pg.sql(case.store.db, f"""
            REVOKE CREATE,TEMPORARY ON DATABASE {case.store.db} FROM PUBLIC;
            GRANT USAGE ON SCHEMA flow_native_v2 TO {READER};
            GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v2 TO {READER}
        """)
    return uid


def export_postgres(pg, root, cases):
    uid = provision_reader(pg, cases)
    host = root / "http"
    catalog = host / "catalog"
    catalog.mkdir(parents=True, mode=0o700)
    profiles = []
    for case in cases:
        [(namespace, incarnation)] = case.store.rows("namespace, incarnation", "deployment")
        path = root / f"{case.name}.json"
        path.touch(mode=0o600)
        path.write_text(json.dumps(dict(
            version=1, socket_dir=str(pg.socket), socket_owner_uid=uid, port=5432,
            database=case.store.db, reader_role=READER, namespace=namespace,
            deployment_incarnation=incarnation)), encoding="utf-8")
        profiles.append(path)
    before = {case.name: case.store.snapshot() for case in cases}
    # The exporter receives only the reader profiles, with no execution DSN.
    out = pg.command("export the PostgreSQL workspace",
                     [pg.flow, "catalog", "export-workspace-postgres", catalog, *profiles])
    for case in cases:
        require(case.store.snapshot() == before[case.name], f"{case.name}: export wrote the database")
    return catalog, json.loads(out)


def visit(session, hash_):
    """A fresh document per page: a hash change can race its predecessor."""
    session.page.goto("about:blank")
    session.goto(hash_)


def browse(catalog, cases, incarnations, evidence):
    """GET-only app journeys over the sealed export, with RustFlow stopped."""
    with browser_test.server(catalog) as (base, seen), sync_playwright() as pw:
        session = browser_test.Session(pw, base, seen, evidence, "named-ancestry")
        page = session.page
        main = page.locator("main")
        try:
            for case, incarnation in zip(cases, incarnations):
                for run in case.runs:
                    visit(session, f"#/runs/{run}?d={incarnation}")
                    browser_test.wait_ready(page, run)
                    expect(page.get_by_role("heading", name="Timeline")).to_be_visible()
                    # The timeline shows attempts: a linked run's bound
                    # tasks have none of their own.
                    for task in ["consumer"] if run == LINKED else ["producer", *case.consumers]:
                        expect(main).to_contain_text(task)
                    expect(page.locator("main p").first).to_contain_text("Succeeded")
                    session.shot(f"{case.name}-{run}")
                if case.runs == [PARENT]:
                    for task in case.consumers:
                        visit(session, f"#/tasks/{task}?d={incarnation}")
                        browser_test.wait_ready(page, task)
                        inputs = page.locator("section.card",
                                              has=page.get_by_role("heading", name="Inputs and outputs"))
                        expect(inputs.get_by_role("link", name="producer", exact=True).first).to_be_visible()
            session.check_clean()
        finally:
            session.close()
    generations = [path for _, path in seen if "/generations/" in path]
    require(generations, "the app read no generation files")


def check_sqlite(root, wheel, *, linked, inactive):
    env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
    flow, _ = install(root, wheel, env)
    cases = build(root, flow, env, linked=linked)
    if inactive:
        for case in cases:
            case.copy(case.deactivate())
    for case in cases:
        case.offline()
        case.ancestry()
    catalog, reply = export_sqlite(root, flow, env, cases)
    check_export(catalog, reply, cases)
    incarnations = [case.store.rows("incarnation", "deployment")[0][0] for case in cases]
    for case in cases:
        case.cwd.rename(case.cwd.with_name(case.name + "-offline"))
    browse(catalog, cases, incarnations, root / "evidence")


def check_postgres(root, wheel, *, linked, inactive):
    pg = Journey(root, shutil.which("docker") or "docker")
    pg.install(wheel)
    with pg.server(POSTGRES_IMAGE, expected_major=16):
        cases = build(root, pg.flow, pg.env, linked=linked, postgres=pg)
        if inactive:
            for case in cases:
                case.deactivate()
        for case in cases:
            case.offline()
            case.ancestry()
        catalog, reply = export_postgres(pg, root, cases)
        check_export(catalog, reply, cases)
        incarnations = [case.store.rows("incarnation", "deployment")[0][0] for case in cases]
    pg.command("PostgreSQL removed", [*pg.docker, "inspect", pg.name], code=1)
    browse(catalog, cases, incarnations, root / "evidence")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--passive-copy", action="store_true")
    mode.add_argument("--linked", action="store_true")
    mode.add_argument("--inactive-linked", action="store_true")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    if args.passive_copy and not args.postgres:
        parser.error("--passive-copy requires --postgres")
    linked = args.linked or args.inactive_linked
    inactive = args.inactive_linked or args.passive_copy
    with tempfile.TemporaryDirectory(prefix="rf-named-ancestry-") as scratch:
        root = Path(scratch).resolve()
        (root / "evidence").mkdir()
        check = check_postgres if args.postgres else check_sqlite
        check(root, wheel, linked=linked, inactive=inactive)
    backend = "PostgreSQL" if args.postgres else "SQLite"
    shape = "selected named rerun" if linked else "named pair and fanout"
    state = " from inactive deployments" if inactive else ""
    print(f"PASS {backend} Python/YAML {shape}: exact engine ancestry{state} and stopped GET-only browse")


if __name__ == "__main__":
    main()
