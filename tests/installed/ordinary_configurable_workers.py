"""Project case K: configurable task execution by workers, as one installed story.

One installed wheel tells the R32-K story on local SQLite or dedicated
socket-only PostgreSQL 16 (``--postgres``). The shared-mode story keeps one
ordinary scalar run and evolves its placement policy while tasks are admitted:

1. Revision 1: ``extract`` and ``load`` run on two workers with distinct
   task-group profiles (``extractors`` selects ``ingestion``, ``loaders``
   selects ``loading`` and holds the ``warehouse`` capability). ``load``
   consumes the accepted ``extract`` value across workers under its own hard
   group route. All tasks are ordinary no-asset tasks. ``audit`` prefers
   ``loaders``, which is busy with ``load`` when ``audit`` becomes ready, so
   the idle eligible extractor takes it; the offline profile never does. ``extract_more`` belongs only to ``backlog``, whose sole profile is
   offline, so it stays queued at epoch zero. Both query directions explain
   every exclusion.
2. Revision 2, while ``load`` and ``notify`` are admitted: ``extract_more`` is
   added to ``ingestion`` with the worker profiles byte-for-byte unchanged. The
   extractor claims it under revision 2 without any profile edit; its exact
   definition is unchanged.
3. Revision 3, still during those claims: one local worker supporting both
   groups (``pipeline`` recursive) replaces the two workers, and ``loaders``
   loses ``warehouse``. The revision-2 runner is stale and admits nothing; the
   original ``load`` completes on its revision-1 fence and ``report`` is
   admitted to ``local`` with the exact accepted predecessors. ``notify`` is
   revoked explicitly, so its late result is refused and the hold blocks
   ``announce``.
4. Revision 4 restarts the logical ``local`` worker: a fresh incarnation,
   no repeated body, the hold and every receipt unchanged; the retired
   incarnation keeps only its own historical admission.

Prospective explain also shows nested ``direct``/``recursive`` scope, an
explicit exclusion, and a contradictory overlapping route refused until
resolved by a task route. A non-subsettable two-asset producer is placed as one
executable unit through ``ordinary_placed_materialization``. On PostgreSQL the
loading group is then an owned stable task domain (WORKER-PLACEMENT section 8):
drained, handed to a restarted logical ``loaders`` slot with the admitted load
retained, the stale owner completes only its own claim and admits nothing, and
resume admits the rest under the new generation.
"""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path
from time import monotonic, sleep

from local_preview import ROOT, require
from ordinary_placed_materialization import check_journey as check_placed_multi_asset
from ordinary_placement import Case, discover, explain_command, placement_denial, wait_rows
from ordinary_placement_routes import check_refused_before_store
from ordinary_rerun import install
from ordinary_resume import wait_for
from postgres_preview import Journey

SOURCE = """\
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")


def hold(name):
    deadline = monotonic() + 40
    while not Path(name + ".release").is_file():
        if monotonic() >= deadline:
            raise RuntimeError("fixture barrier timed out")
        sleep(0.01)


@task
def extract():
    record("extract")
    return 40


@task(inputs={"value": "extract"})
def load(value):
    record("load")
    hold("load")
    return value + 2


@task
def extract_more():
    record("extract_more")
    return 2


@task(inputs={"loaded": "load", "more": "extract_more"})
def report(loaded, more):
    record("report")
    assert (loaded, more) == (42, 2)
    return loaded + more


@task(after=["extract"])
def stage():
    record("stage")
    deadline = monotonic() + 40
    while not Path("load.effect").is_file():
        if monotonic() >= deadline:
            raise RuntimeError("fixture barrier timed out")
        sleep(0.01)
    return True


@task(after=["stage"])
def audit():
    record("audit")
    return None


@task(after=["audit"])
def notify():
    record("notify")
    hold("notify")
    return 1


@task(after=["notify"])
def announce():
    record("announce")
    return 5
"""
TASKS = ("announce", "audit", "extract", "extract_more", "load", "notify", "report", "stage")
RAN = ("extract", "load", "stage", "notify", "audit", "extract_more", "report")


def direct(name):
    return {"name": name, "scope": "direct"}


def recursive(name):
    return {"name": name, "scope": "recursive"}


PROFILES = {
    "extractors": {"allow": {"groups": [direct("ingestion"), direct("maintenance")]}},
    "loaders": {
        "capabilities": ["warehouse"],
        "allow": {"groups": [direct("loading"), direct("maintenance")]},
    },
    "spare": {"online": False, "allow": {"groups": [direct("backlog")]}},
}


def distinct_profiles():
    """Revision 1: two workers with distinct task-group profiles."""
    return {
        "groups": {
            "ingestion": {"tasks": ["extract"]},
            "loading": {"tasks": ["load", "report"]},
            "pipeline": {"children": ["ingestion", "loading"]},
            "backlog": {"tasks": ["extract_more"]},
            "maintenance": {"tasks": ["stage", "audit", "notify", "announce"]},
        },
        "group_routes": {"loading": ["loaders"]},
        "task_routes": {"stage": ["extractors"], "notify": ["extractors"]},
        "requires": {"load": ["warehouse"], "report": ["warehouse"]},
        "prefer": {"audit": "loaders"},
        "profiles": json.loads(json.dumps(PROFILES)),
        "retain_offline": True,
    }


def membership_update():
    """Revision 2: extract_more joins ingestion; profiles are untouched."""
    config = distinct_profiles() | {"expected_revision": 1}
    config["groups"]["ingestion"] = {"tasks": ["extract", "extract_more"]}
    config.pop("prefer")
    return config


def one_local_worker(expected):
    """Revision 3+: one local worker selects both groups; loaders lose warehouse."""
    config = membership_update() | {"expected_revision": expected}
    config["group_routes"] = {"loading": ["loaders", "local"]}
    config["task_routes"] = {"stage": ["extractors", "local"], "notify": ["extractors", "local"]}
    config["profiles"] = {
        "extractors": PROFILES["extractors"] | {"online": False},
        "loaders": PROFILES["loaders"] | {"online": False, "capabilities": []},
        "spare": PROFILES["spare"],
        "local": {
            "capabilities": ["warehouse"],
            "allow": {"groups": [recursive("pipeline"), direct("maintenance")]},
        },
    }
    return config


def by_task(case):
    return {row[0]: row for row in case.attempts()}


def task_explanations(found):
    """Map each registered slot to (compatible, reason codes) for one task."""
    slots = {w["worker_incarnation"]: w["worker_slot"] for w in found["current_workers"]}
    return {
        slots[w["worker_incarnation"]]: (w["compatible"], [r["code"] for r in w["reasons"]])
        for w in found["registered_workers"]
    }


def worker_view(case, incarnation):
    found = json.loads(case.run(
        f"discover tasks for {incarnation}",
        [case.journey.flow, "discover-placement", "--worker", incarnation, *case.storage],
    ))
    return found, {row["invocation"]["task"]: row for row in found["tasks"]}


def explain(case, config, direction, name, **kwargs):
    case.set_policy({key: value for key, value in config.items() if key != "expected_revision"})
    return case.run(f"explain {direction} {name}", explain_command(case, direction, name), **kwargs)


def check_prospective(case):
    """Nested scope, explicit exclusion and overlapping routes, before any store."""
    rows = {
        row["task"]: (row["compatible"], [r["code"] for r in row["reasons"]])
        for row in json.loads(explain(case, one_local_worker(3), "worker", "local"))["matches"]
    }
    require(rows == {task: (True, []) for task in TASKS},
            f"recursive pipeline selection did not cover nested members: {rows}")
    nested = one_local_worker(3)
    nested["profiles"]["local"]["allow"]["groups"][0] = direct("pipeline")
    nested["profiles"]["local"]["exclude"] = {"tasks": ["audit"]}
    rows = {
        row["task"]: [r["code"] for r in row["reasons"]]
        for row in json.loads(explain(case, nested, "worker", "local", codes=(0,)))["matches"]
    }
    require(rows["extract"] == rows["load"] == rows["report"] == rows["extract_more"]
            == ["outside_allow_list"] and rows["audit"] == ["explicitly_excluded"]
            and rows["notify"] == rows["announce"] == rows["stage"] == [],
            f"direct scope or exclusion was not explained: {rows}")
    overlapping = one_local_worker(3)
    overlapping["group_routes"] = {"loading": ["loaders", "local"], "pipeline": ["local"]}
    case.set_policy({k: v for k, v in overlapping.items() if k != "expected_revision"})
    result = subprocess.run(explain_command(case, "task", "load"), cwd=case.cwd, env=case.env,
                            capture_output=True, text=True, timeout=15, check=False)
    require(result.returncode == 2 and "contradictory routes: task extract" not in result.stderr
            and "task load: group loading routes it to [loaders, local] and group pipeline "
            "routes it to [local]" in result.stderr,
            f"overlapping routes were not refused with their contradiction: {result.stderr}")
    overlapping["task_routes"] = {**overlapping["task_routes"], "load": ["local"], "report": ["local"]}
    resolved = json.loads(explain(case, overlapping, "task", "load"))
    require([(m["worker"], m["compatible"]) for m in resolved["matches"]]
            == [("extractors", False), ("loaders", False), ("local", True), ("spare", False)],
            f"explicit task route did not resolve the overlap: {resolved}")
    require(not case.db.exists() or case.pg, "prospective explain created a store")
    print("Prospective: recursive/direct nesting, exclusion and overlap resolution explained",
          flush=True)


def check_story(case):
    case.source.write_text(SOURCE, encoding="utf-8")
    check_prospective(case)
    finished = "complete" if case.pg else "accepted"
    active = "active" if case.pg else "dispatch"
    zero = "0" if case.pg else 0
    one = "1" if case.pg else 1
    receipts_sql = (f"SELECT task, attempt, commit_id, outcome FROM {case.schema}acceptance ORDER BY task"
                    if case.pg else "SELECT * FROM accepted ORDER BY task")
    releases = [case.cwd / "load.release", case.cwd / "notify.release"]
    revision1 = distinct_profiles()
    revision2 = membership_update()
    require(revision2["profiles"] == revision1["profiles"], "revision 2 edited a worker profile")
    try:
        case.set_policy(revision1)
        with case.live(case.cli("run")) as original:
            wait_for(case.cwd / "load.effect", original)
            wait_for(case.cwd / "notify.effect", original)
            wait_rows(case, f"SELECT task, state FROM {case.schema}invocation WHERE task IN "
                      "('audit', 'extract', 'stage') ORDER BY task",
                      [("audit", finished), ("extract", finished), ("stage", finished)],
                      original, "revision 1 roots")
            first = by_task(case)
            # audit prefers loaders, which is busy with load when stage makes
            # audit ready, so the idle eligible extractor takes it; the
            # offline spare is never a fallback.
            require(
                first.keys() == {"extract", "load", "stage", "notify", "audit"}
                and first["extract"][3:] == ("extractors", 1, 1, finished)
                and first["stage"][3:] == ("extractors", 1, 1, finished)
                and first["load"][3:] == ("loaders", 1, 1, active)
                and first["notify"][3:] == ("extractors", 1, 1, active)
                and first["audit"][3:] == ("extractors", 1, 1, finished),
                f"distinct profiles or soft fallback did not behave as configured: {first}",
            )
            audit = json.loads(discover(case, "audit"))
            require(task_explanations(audit) == {"extractors": (True, []), "loaders": (True, [])}
                    and not audit["offline_profiles"][0]["compatible"],
                    f"audit preference was not within its eligible set: {audit}")
            require(first["extract"][2] != first["load"][2], "extract and load shared a worker")
            # Task-to-worker: every exclusion is explained by hard policy.
            load = json.loads(discover(case, "load"))
            require(task_explanations(load) == {
                "extractors": (False, ["outside_allow_list", "slot_mismatch", "missing_capability"]),
                "loaders": (True, []),
            } and load["offline_profiles"][0]["worker_slot"] == "spare"
                and not load["offline_profiles"][0]["compatible"],
                f"load placement was not explained: {load}")
            queued = json.loads(discover(case, "extract_more"))
            require(
                queued["attempts"] == [] and queued["compatible_registered_workers"] == []
                and task_explanations(queued) == {"extractors": (False, ["outside_allow_list"]),
                                                  "loaders": (False, ["outside_allow_list"])}
                and [(p["worker_slot"], p["compatible"]) for p in queued["offline_profiles"]]
                == [("spare", True)],
                f"queued backlog task did not explain its offline capacity: {queued}",
            )
            definition = queued["definition"]
            require(case.rows(f"SELECT task, epoch FROM {case.schema}invocation WHERE task = "
                              "'extract_more'") == [("extract_more", zero)],
                    "offline-only work consumed an epoch")
            # Worker-to-task for the extractor.
            view, rows = worker_view(case, first["extract"][2])
            require(view["worker_slot"] == "extractors" and view["accepted"] is True
                    and [t for t, r in rows.items() if r["compatible"]]
                    == ["announce", "audit", "extract", "notify", "stage"]
                    and [r["code"] for r in rows["report"]["reasons"]]
                    == ["outside_allow_list", "slot_mismatch", "missing_capability"],
                    f"extractor worker discovery: {view}")
            print("Revision 1: extract on extractors, load admitted on loaders, extract_more "
                  "queued at epoch 0 for its offline profile", flush=True)

            # Revision 2: add extract_more to ingestion without editing profiles.
            case.set_policy(revision2)
            with case.live(case.cli("resume")) as membership:
                wait_for(case.cwd / "extract_more.effect", membership)
                wait_rows(case, f"SELECT task, state FROM {case.schema}invocation WHERE task = "
                          "'extract_more'", [("extract_more", finished)], membership,
                          "membership update admission")
                second = by_task(case)
                require(
                    {t: second[t] for t in first} == first
                    and second["extract_more"][3:] == ("extractors", 1, 2, finished)
                    and second["extract_more"][2] != first["extract"][2],
                    f"membership update changed an admitted grant or missed revision 2: {second}",
                )
                moved = json.loads(discover(case, "extract_more"))
                require(moved["definition"] == definition and moved["placement_revision"] == 2
                        and task_explanations(moved) == {
                            "extractors": (True, []), "loaders": (False, ["outside_allow_list"])},
                        f"group membership did not make the extractor eligible: {moved}")
                require(placement_denial(case, "report", first["load"][2])
                        == {"status": "denied", "code": "worker_not_accepted"},
                        "original loader remained accepted after the membership revision")

                # Revision 3: one local worker supports both groups, during the claims.
                case.set_policy(one_local_worker(2))
                with case.live(case.cli("resume")) as local:
                    deadline = monotonic() + 15
                    while membership.poll() is None:
                        require(monotonic() < deadline, "stale revision-2 runner kept running")
                        sleep(0.02)
                    stale = json.loads(case.result("stale revision-2 runner", membership, (1,)))
                    require(stale["tasks"]["report"] == {"status": "pending"},
                            f"stale revision-2 runner admitted work: {stale}")
                    require(json.loads(case.inspect())["placement_revision"] == 3,
                            "revision 3 was not installed")
                    third = by_task(case)
                    require(third == second, f"capability update changed admitted grants: {third}")
                    current = json.loads(discover(case, "report"))
                    require(task_explanations(current) == {"local": (True, [])}
                            and {p["worker_slot"]: (p["compatible"], [r["code"] for r in p["reasons"]])
                                 for p in current["offline_profiles"]}["loaders"]
                            == (False, ["missing_capability"]),
                            f"capability withdrawal was not explained: {current}")
                    # The original loader completes on its own revision-1 fence.
                    releases[0].touch()
                    wait_for(case.cwd / "report.effect", local)
                    wait_rows(case, f"SELECT task, state FROM {case.schema}invocation WHERE task IN "
                              "('load', 'report') ORDER BY task",
                              [("load", finished), ("report", finished)], local, "report")
                    # Explicit revocation is task recovery, not a policy edit.
                    ack = json.loads(case.run("revoke notify",
                                              [case.journey.flow, "cancel", "notify", *case.storage]))
                    require(ack == {"version": 1, "task": "notify", "disposition": "held"},
                            f"wrong revocation acknowledgement: {ack}")
                    releases[1].touch()
                    late, late_err = original.communicate(timeout=20)
                    require(original.returncode == 2 and any(
                        d in late_err for d in ("refused by the native fence",
                                                "authority could not be confirmed")),
                        f"late revoked notify was not fenced: {original.returncode} {late_err}")
                    drained = json.loads(case.result("local worker drains", local, (1,)))
    finally:
        for release in releases:
            release.touch()
    require(drained.pop("placement_revision") == 3, "wrong local revision")
    outcome = {t: (e["status"], e.get("value")) for t, e in drained["tasks"].items()}
    require(outcome == {
        "extract": ("succeeded", 40), "load": ("succeeded", 42), "extract_more": ("succeeded", 2),
        "report": ("succeeded", 44), "audit": ("succeeded", None), "stage": ("succeeded", True),
        "notify": ("held", None),
        "announce": ("blocked", None),
    }, f"wrong story outcome: {drained}")
    settled = by_task(case)
    require(
        settled["load"][:-1] == first["load"][:-1] and settled["load"][-1] == finished
        and settled["report"][3:] == ("local", 1, 3, finished)
        and settled["notify"][:-1] == first["notify"][:-1] and settled["notify"][-1] == "held"
        and settled.keys() == set(RAN),
        f"original fences or current-policy admission were not kept: {settled}",
    )
    case.effects(RAN)
    receipts = case.rows(receipts_sql)
    old_local = settled["report"][2]
    print("Revisions 2-3: extract_more joined ingestion without profile edits; one local worker "
          "took report after the original load fence; notify held", flush=True)

    # Revision 4: restart the logical local worker.
    case.set_policy(one_local_worker(3))
    again = json.loads(case.run("restart the local worker", case.cli("resume"), codes=(1,)))
    require(again.pop("placement_revision") == 4 and again == drained,
            f"restart changed retained outcomes: {again}")
    require(by_task(case) == settled and case.rows(receipts_sql) == receipts,
            "restart changed attempts or receipts")
    found = json.loads(discover(case, "report"))
    [fresh] = [w["worker_incarnation"] for w in found["current_workers"]]
    require(fresh != old_local and task_explanations(found) == {"local": (True, [])},
            f"restart did not register a fresh local incarnation: {found}")
    retired, retired_rows = worker_view(case, old_local)
    require(retired["accepted"] is False and retired["worker_slot"] == "local"
            and [(a["attempt_epoch"], a["placement_revision"])
                 for a in retired_rows["report"]["attempts"]] == [(1, 3)]
            and all(not retired_rows[t]["attempts"] for t in TASKS if t != "report"),
            f"retired incarnation lost or gained admissions: {retired}")
    historical = json.loads(case.run("inspect original load admission", [
        case.journey.flow, "inspect-placement", *(found["invocation"][k] for k in ("run", "revision")),
        "load", first["load"][2], *case.storage, "--attempt-epoch", "1"]))
    require(historical["policy"] == {"status": "compatible"} and historical["placement_revision"] == 1,
            f"original load admission changed: {historical}")
    case.effects(RAN)
    require(case.rows(f"SELECT task, epoch FROM {case.schema}invocation WHERE task = 'announce'")
            == [("announce", zero)] and case.rows(
                f"SELECT epoch FROM {case.schema}invocation WHERE task = 'notify'") == [(one,)],
            "hold or blocked successor changed epoch")
    print("Revision 4: restarted local slot with a fresh incarnation; nothing repeated", flush=True)


OWNED_SOURCE = """\
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")


@task
def extract():
    record("extract")
    return 40


@task(inputs={"value": "extract"})
def load(value):
    record("load")
    deadline = monotonic() + 40
    while not Path("load.release").is_file():
        if monotonic() >= deadline:
            raise RuntimeError("fixture barrier timed out")
        sleep(0.01)
    return value + 2


@task(inputs={"value": "load"})
def report(value):
    record("report")
    return value
"""


def owned_configuration():
    """WORKER-PLACEMENT section 8 with both groups owned.

    The installed owned mode requires every invocation to belong to exactly
    one domain, so ingestion is its own domain rather than shared.
    """
    return {
        "groups": {"ingestion": {"tasks": ["extract"]}, "loading": {"tasks": ["load", "report"]}},
        "requires": {"load": ["warehouse"], "report": ["warehouse"]},
        "profiles": {
            "extractors": {"allow": {"groups": [direct("ingestion")]}},
            "loaders": {"capabilities": ["warehouse"], "allow": {"groups": [direct("loading")]}},
        },
        "domains": {
            "ingest": {"members": {"groups": [direct("ingestion")]}, "owner_slot": "extractors"},
            "load_tasks": {"members": {"groups": [direct("loading")]}, "owner_slot": "loaders"},
        },
    }


def check_owned_domain(journey):
    """Drain/reassign a stable task domain to a restarted slot; the stale owner returns."""
    case = Case(journey, "k_owned", True)
    case.source.write_text(OWNED_SOURCE, encoding="utf-8")
    # Owned mode partitions the graph: a shared ingestion task beside an owned
    # loading domain is explained before any store write, as is a task in two.
    mixed = owned_configuration()
    del mixed["domains"]["ingest"]
    check_refused_before_store(
        case, "mixed shared and owned tasks", mixed,
        "invalid ordinary placement configuration: owned domains must assign every task to "
        "exactly one domain: task extract is in no domain; owned mode has no shared tasks, so "
        "add each task to one domain or omit domains for shared mode")
    doubled = owned_configuration()
    doubled["domains"]["ingest"]["members"]["tasks"] = ["load"]
    check_refused_before_store(
        case, "task in two domains", doubled,
        "owned domains must assign every task to exactly one domain: task load is in domains "
        "ingest, load_tasks;")
    case.set_policy(owned_configuration())
    flow = journey.flow

    def operator(op, *extra):
        return json.loads(case.run(f"placement-domain {op}",
                                   [flow, "placement-domain", op, "load_tasks", "--postgres", *extra]))

    admissions = """
        SELECT a.task, w.logical_id, a.worker, a.state, s.generation
        FROM flow_native_v1.attempt a
        JOIN flow_native_v1.worker w ON w.incarnation = a.worker
        JOIN flow_native_v1.scheduling_domain_admission s ON s.attempt = a.id
        ORDER BY a.task, a.epoch
    """
    with case.live(case.cli("run")) as original:
        wait_for(case.cwd / "load.effect", original)
        domain = operator("inspect")
        owner = domain["owner"]
        require(domain["generation"] == 1 and domain["members"] == ["load", "report"]
                and domain["eligible_slots"] == ["loaders"]
                and domain["eligible_registered_workers"] == {"loaders": owner},
                f"wrong initial owned domain: {domain}")
        [extract, load] = case.rows(admissions)
        require(extract[:2] == ("extract", "extractors") and extract[3:] == ("complete", "1")
                and load[:2] == ("load", "loaders") and load[2:] == (owner, "active", "1"),
                f"owned load was not admitted by its owner: {extract} {load}")
        drained = operator("drain", "--token", domain["token"])
        require(drained["draining"], "drain did not stop new admissions")
        moved = operator("handoff", "--token", drained["token"], "--worker-slot", "loaders",
                         "--retain-active")
        fresh = moved["owner"]
        require(fresh != owner and moved["generation"] == 2 and not moved["draining"]
                and moved["placement_revision"] == 2,
                f"restarted logical owner was not installed: {moved}")
        require(case.rows(admissions)[1] == load, "domain transfer changed the active claim")
        case.release.touch()
        (case.cwd / "load.release").touch()
        stale = json.loads(case.result("stale owner returns", original, (1,)))
    require(stale["tasks"]["load"]["value"] == 42 and stale["tasks"]["report"] == {"status": "pending"},
            f"stale owner did not complete only its own claim: {stale}")
    case.set_policy(owned_configuration() | {"expected_revision": 2})
    final = json.loads(case.run("resume under the new generation", case.cli("resume")))
    require(final["tasks"]["report"]["value"] == 42 and final["tasks"]["load"]["value"] == 42,
            f"replacement did not finish the domain: {final}")
    rows = case.rows(admissions)
    require([r[:2] + r[3:] for r in rows] == [
        ("extract", "extractors", "complete", "1"), ("load", "loaders", "complete", "1"),
        ("report", "loaders", "complete", "2")] and rows[1][2] == owner and rows[2][2] == fresh,
        f"owned admissions did not follow generations: {rows}")
    case.effects(("extract", "load", "report"))
    print("Owned load_tasks domain: drained, handed to a restarted loaders slot with load "
          "retained; stale owner completed only its claim; report admitted at generation 2",
          flush=True)


def run_story(journey, postgres, root, flow):
    check_story(Case(journey, "k_story", postgres))
    multi = root / "multi-asset"
    multi.mkdir()
    check_placed_multi_asset(multi, flow, journey.env, journey if postgres else None)
    print("MultiAsset: one indivisible two-asset invocation placed on one eligible worker",
          flush=True)
    if postgres:
        check_owned_domain(journey)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use disposable socket-only PG16")
    parser.add_argument("--image", default="postgres:16.4", help="cached PG16 image for --postgres")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-k-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, Path(docker).resolve() if docker else None)
            flow, _ = install(root, wheel, journey.env)
            if args.postgres:
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108, "use a shorter TMPDIR")
                with journey.server(args.image, persistent=True) as version:
                    backend = f"PostgreSQL {version}"
                    run_story(journey, True, root, flow)
            else:
                run_story(journey, False, root, flow)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed configurable workers ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed configurable workers ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
