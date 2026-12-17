"""Exercise installed fixed owned domains on dedicated socket-only PostgreSQL.

The default journey uses scalar tasks. ``--retain-active`` runs the explicit
retained-active handoff. ``--objects`` runs owned domains over a managed local
object graph: the in-flight producer's encoded bytes are verified and accepted
once across a retained handoff, the stale owner admits nothing further, and
an ordinary drain-first fresh handoff then lets the replacement decode the
retained object.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
from time import monotonic, sleep

from ordinary_placement import Case
from ordinary_postgres_placed_json_recovery import retained_rows
from ordinary_recovery import copy_postgres
from ordinary_resume import wait_for
from postgres_preview import Journey, require


SOURCE = """\
from pathlib import Path
from time import monotonic, sleep
from flow_sdk.local import task

def enter(name):
    with Path(name + ".effect").open("ab") as effects:
        effects.write(b"once\\n")

def wait_for_release(name):
    limit = monotonic() + 45
    while not Path(name).exists():
        assert monotonic() < limit
        sleep(0.02)

@task
def a_hold():
    enter("a_hold")
    wait_for_release("release-held")
    return None

@task
def b_producer():
    enter("b_producer")
    wait_for_release("release")
    return -7

@task(inputs={"value": "b_producer"})
def c_consumer(value):
    assert value == -7
    enter("c_consumer")
    return 42

@task
def archive():
    enter("archive")
    return False
"""

SDK = """\
import json
import sys
from flow_sdk import local
op, domain, *args = sys.argv[1:]
if op == "inspect":
    result = local.inspect_placement_domain(domain)
elif op == "drain":
    result = local.drain_placement_domain(domain, token=args[0])
elif op == "handoff-fresh":
    result = local.handoff_placement_domain(domain, token=args[0], worker_slot=args[1])
elif op == "handoff-retain":
    result = local.handoff_placement_domain(domain, args[1], token=args[0], retain_active=True)
else:
    result = local.handoff_placement_domain(domain, args[1], token=args[0])
print(json.dumps(result))
"""


def configuration():
    return {
        "groups": {
            "pipeline": {"children": ["roots", "downstream"]},
            "roots": {"tasks": ["a_hold", "b_producer"]},
            "downstream": {"tasks": ["c_consumer"]},
        },
        "requires": {"a_hold": ["main"], "b_producer": ["main"],
                     "c_consumer": ["main"], "archive": ["archive"]},
        "profiles": {
            "original": {"capabilities": ["main"]},
            "replacement": {"capabilities": ["main", "archive"]},
            "offline": {"online": False, "capabilities": ["archive"]},
        },
        "domains": {
            "pipeline": {"members": {"groups": [{"name": "pipeline", "scope": "recursive"}]},
                         "owner_slot": "original"},
            "archive": {"members": {"tasks": ["archive"]}, "owner_slot": "offline"},
        },
    }


def journey(pg, stale_fence_probe=None):
    case = Case(pg, "owned_install", True)
    case.source.write_text(SOURCE, encoding="utf-8")
    case.set_policy(configuration())
    flow = pg.flow

    def operator(op, domain, token=None, worker=None, *, slot=None):
        return [flow, "placement-domain", op, domain, "--postgres",
                *(["--token", token] if token is not None else []),
                *(["--worker-incarnation", worker] if worker is not None else []),
                *(["--worker-slot", slot] if slot is not None else [])]

    def inspect(domain):
        return json.loads(case.run("inspect owned domain", operator("inspect", domain)))

    def sdk(op, domain, *args):
        return json.loads(case.run("SDK placement domain", [
            flow.with_name("python"), "-I", "-c", SDK, op, domain, *args,
        ]))

    with case.live(case.cli("run")) as original:
        try:
            wait_for(case.cwd / "a_hold.effect", original)
            pipeline = sdk("inspect", "pipeline")
            archive = inspect("archive")
            require(pipeline["placement_revision"] == 1 and pipeline["generation"] == 1
                    and pipeline["members"] == ["a_hold", "b_producer", "c_consumer"],
                    "wrong initial domain projection")
            replacement = pipeline["eligible_registered_workers"]["replacement"]
            owner = pipeline["eligible_registered_workers"]["original"]
            require(pipeline["owner"] == owner and archive["owner"] is None and archive["draining"]
                    and archive["eligible_slots"] == ["offline", "replacement"],
                    "compatible offline initial owner was not queued")
            case.run("crossed domain token", operator("drain", "pipeline", archive["token"]), codes=(2,))
            case.run("cancel original admitted task", [flow, "cancel", "a_hold", "--postgres"])
        finally:
            (case.cwd / "release-held").touch()
        _, stderr = original.communicate(timeout=15)
        require(original.returncode == 2 and "fence" in stderr,
                f"cancel did not fence the original runner: {stderr}")
    case.release.unlink()
    [held] = case.attempts()
    require(held[0] == "a_hold" and held[2] == owner and held[-1] == "held", "original hold lost")

    before = case.snapshot()
    exact = case.source.read_bytes()
    case.source.unlink()
    case.config.unlink()
    require(inspect("pipeline") == pipeline and sdk("inspect", "archive") == archive
            and case.snapshot() == before, "stopped inspection changed applied ownership")
    case.source.write_bytes(exact)

    reopened = configuration() | {"expected_revision": 1}
    for altered in (
        configuration() | {"expected_revision": 2},
        {"expected_revision": 1, **{key: value for key, value in configuration().items() if key != "domains"}},
        reopened | {"domains": {**reopened["domains"], "pipeline": {
            **reopened["domains"]["pipeline"], "owner_slot": "replacement",
        }}},
        reopened | {"domains": {
            "pipeline": {"members": {"tasks": ["a_hold", "c_consumer"]}, "owner_slot": "original"},
            "archive": {"members": {"tasks": ["archive", "b_producer"]}, "owner_slot": "replacement"},
        }},
    ):
        case.set_policy(altered)
        case.run("wrong retained owned plan", case.cli("resume"), codes=(2,))
        require(case.snapshot() == before, "refused reopen changed ownership or attempts")
    case.set_policy(reopened)
    case.source.write_bytes(exact + b"\n# different retained source\n")
    case.run("refuse a different source revision", case.cli("resume"), codes=(2,))
    require(case.snapshot() == before, "source mismatch changed the retained plan")
    case.source.write_bytes(exact)

    def lease():
        return int(case.rows("SELECT deadline_ms FROM flow_native_v1.attempt WHERE task='b_producer'")[0][0])

    with case.live(case.cli("resume")) as original:
        wait_for(case.cwd / "b_producer.effect", original)
        [_, initial] = case.attempts()
        initial_deadline = lease()
        drained = sdk("drain", "pipeline", pipeline["token"])
        require(drained["draining"] and drained["token"] == pipeline["token"],
                "drain changed the original grant")
        case.run("handoff with a live attempt",
                 operator("handoff", "pipeline", drained["token"], replacement), codes=(2,))
        case.run("replace incumbent with a live attempt",
                 operator("handoff", "pipeline", drained["token"], slot="original"), codes=(2,))
        case.run("refuse snapshot with a live owned attempt", [
            flow, "recovery-deactivate", "--postgres", "--expect-incarnation",
            drained["deployment"]["incarnation"],
        ], codes=(2,))
        until = monotonic() + 16
        while lease() <= initial_deadline:
            require(monotonic() < until and original.poll() is None,
                    "drain prevented renewal of the original fence")
            sleep(0.05)
        case.release.touch()
        report = json.loads(case.result("drained owner completes", original, (1,)))
    require(case.attempts() == [held, (*initial[:-1], "complete")]
            and report["tasks"]["b_producer"]["value"] == -7
            and report["tasks"]["c_consumer"] == {"status": "pending"},
            "drain replaced the original fence or admitted new work")
    acceptance = "SELECT task, attempt, commit_id, outcome FROM flow_native_v1.acceptance ORDER BY task"
    [receipt] = case.rows(acceptance)
    require(receipt[1] == initial[1], "drain changed the original receipt")

    # Both actual operator processes race with the same inspected grant.
    def race():
        attempt = subprocess.run(
            operator("handoff", "pipeline", drained["token"], slot="original"),
            cwd=case.cwd, env=case.env, capture_output=True, timeout=10,
        )
        return attempt.returncode, attempt.stdout

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = sorted(pool.map(lambda _: race(), range(2)))
    require([code for code, _ in outcomes] == [0, 2] and not outcomes[1][1],
            "competing handoffs did not settle one generation")
    applied = json.loads(outcomes[0][1])
    fresh = applied["owner"]
    require(applied == inspect("pipeline") and fresh not in (owner, replacement)
            and applied["eligible_registered_workers"]["original"] == fresh
            and applied["eligible_slots"] == pipeline["eligible_slots"]
            and applied["generation"] == 2 and applied["placement_revision"] == 2
            and not applied["draining"], "wrong applied replacement")
    case.run("refuse stale pipeline token",
             operator("handoff", "pipeline", pipeline["token"], slot="original"), codes=(2,))
    revision_token = applied["token"].replace("/2/pipeline/", "/1/pipeline/")
    case.run("refuse crossed policy revision", operator("drain", "pipeline", revision_token), codes=(2,))
    incarnation, rest = applied["token"].split("/", 1)
    other_incarnation = ("a" if incarnation[0] != "a" else "b") + incarnation[1:]
    case.run("refuse crossed deployment",
             operator("drain", "pipeline", f"{other_incarnation}/{rest}"), codes=(2,))
    require(inspect("pipeline") == applied and case.rows(acceptance) == [receipt],
            "stale operator changed ownership or receipt")
    queued = inspect("archive")
    require(queued["owner"] is None and queued["generation"] == archive["generation"]
            and queued["eligible_slots"] == archive["eligible_slots"] and queued["draining"],
            "offline domain did not remain queued across roster publication")
    case.run("refuse old roster token for the unchanged domain generation",
             operator("handoff", "archive", archive["token"], slot="offline"), codes=(2,))
    case.run("refuse an incompatible accepted worker",
             operator("handoff", "archive", queued["token"], owner), codes=(2,))
    case.run("refuse replacing an accepted slot that is not the incumbent",
             operator("handoff", "archive", queued["token"], slot="replacement"), codes=(2,))
    awakened = sdk("handoff-fresh", "archive", queued["token"], "offline")
    enrolled = awakened["owner"]
    require(enrolled not in (owner, replacement, fresh)
            and awakened["eligible_registered_workers"]["offline"] == enrolled
            and awakened["eligible_slots"] == archive["eligible_slots"]
            and awakened["generation"] == 2 and awakened["placement_revision"] == 3,
            "fresh operator could not register the retained offline slot")

    case.run("refuse resume at the old roster revision", case.cli("resume"), codes=(2,))
    newest = reopened | {"expected_revision": 3}
    edited = newest | {"profiles": {
        **newest["profiles"], "offline": {"online": True, "capabilities": ["archive"]},
    }}
    case.set_policy(edited)
    case.run("refuse editing the authored online declaration", case.cli("resume"), codes=(2,))
    case.set_policy(newest)
    final = json.loads(case.run("resume the applied domains", case.sdk("resume"), codes=(1,)))
    require(final["tasks"]["a_hold"] == {"status": "held"}
            and final["tasks"]["c_consumer"]["value"] == 42
            and final["tasks"]["archive"]["value"] is False,
            "replacement repeated a hold or failed to consume the original input")
    expected_facts = {
        "a_hold": (owner, 1, 1, "held"),
        "b_producer": (owner, 1, 1, "complete"),
        "c_consumer": (fresh, 1, 3, "complete"),
        "archive": (enrolled, 1, 3, "complete"),
    }
    require({row[0]: (row[2], *row[4:]) for row in case.attempts()} == expected_facts
            and receipt in case.rows(acceptance), "replacement changed original native authority")
    case.effects(expected_facts)
    case.source.unlink()
    case.config.unlink()
    require(json.loads(case.inspect()) == final and inspect("archive") == awakened,
            "source-free inspection lost the final state")
    case.set_policy(newest)
    case.source.write_bytes(exact)
    check_passive_restore(case, final, awakened, operator, stale_fence_probe)


def retained_journey(pg):
    """R32-P37/WP09 and R32-P38 through the installed CLI and SDK.

    An explicitly allowed handoff leaves the original runner's active claim in
    place. That runner completes it on its own fence but cannot admit further
    work under its old grant; the replacement admits the rest once.
    """
    case = Case(pg, "owned_retained", True)
    case.source.write_text(SOURCE, encoding="utf-8")
    case.set_policy(configuration())
    flow = pg.flow

    def operator(op, domain, token=None, worker=None, *, retain=False):
        return [flow, "placement-domain", op, domain, "--postgres",
                *(["--token", token] if token is not None else []),
                *(["--worker-incarnation", worker] if worker is not None else []),
                *(["--retain-active"] if retain else [])]

    def inspect(domain):
        return json.loads(case.run("inspect owned domain", operator("inspect", domain)))

    def sdk(op, domain, *args):
        return json.loads(case.run("SDK placement domain", [
            flow.with_name("python"), "-I", "-c", SDK, op, domain, *args,
        ]))

    admissions = """
        SELECT a.task, a.worker, a.state, s.generation
        FROM flow_native_v1.attempt a
        JOIN flow_native_v1.scheduling_domain_admission s ON s.attempt = a.id
        ORDER BY a.task, a.epoch
    """
    with case.live(case.cli("run")) as original:
        try:
            wait_for(case.cwd / "a_hold.effect", original)
            pipeline = inspect("pipeline")
            owner = pipeline["eligible_registered_workers"]["original"]
            replacement = pipeline["eligible_registered_workers"]["replacement"]
            [active] = case.attempts()
            require(active[0] == "a_hold" and active[2] == owner and active[-1] == "active",
                    "original owner did not admit the first task")
            before = case.snapshot()
            case.run("retained handoff still requires drain",
                     operator("handoff", "pipeline", pipeline["token"], replacement, retain=True),
                     codes=(2,))
            case.run("retain-active is only a handoff option",
                     operator("drain", "pipeline", pipeline["token"], retain=True), codes=(2,))
            require(case.snapshot() == before, "refused operator changed ownership or attempts")
            drained = sdk("drain", "pipeline", pipeline["token"])
            case.run("ordinary handoff waits for the active task",
                     operator("handoff", "pipeline", drained["token"], replacement), codes=(2,))
            moved = sdk("handoff-retain", "pipeline", drained["token"], replacement)
            require(moved["owner"] == replacement and moved["generation"] == 2
                    and moved["placement_revision"] == pipeline["placement_revision"]
                    and not moved["draining"] and moved == inspect("pipeline"),
                    "retained handoff did not publish the replacement generation")
            require(case.attempts() == [active],
                    "domain transfer changed or duplicated the active claim")
            case.run("stale token after retained handoff",
                     operator("handoff", "pipeline", drained["token"], replacement, retain=True),
                     codes=(2,))
        finally:
            (case.cwd / "release-held").touch()
        # The original runner keeps its claim and completes it, then returns
        # to discovery with a stale grant and admits nothing further.
        report = json.loads(case.result("stale owner completes its admitted task", original, (1,)))
    held_row = report["tasks"]["a_hold"]
    require(held_row.get("status") == "succeeded" and "value" in held_row and held_row["value"] is None
            and report["tasks"]["b_producer"] == {"status": "pending"},
            f"stale owner did not complete only its own admitted task: {report}")
    [completed] = case.attempts()
    require(completed == (*active[:-1], "complete"), "transfer replaced the original fence")
    acceptance = "SELECT task, attempt, commit_id, outcome FROM flow_native_v1.acceptance ORDER BY task"
    [receipt] = case.rows(acceptance)
    require(receipt[0] == "a_hold" and receipt[1] == active[1], "original receipt was not accepted")
    require(case.rows(admissions) == [("a_hold", owner, "complete", "1")],
            "stale owner admitted new work")

    case.release.touch()
    case.set_policy(configuration() | {"expected_revision": 1})
    final = json.loads(case.run("replacement admits the remaining work", case.cli("resume"), codes=(1,)))
    require(final["tasks"]["a_hold"] == report["tasks"]["a_hold"]
            and final["tasks"]["b_producer"]["value"] == -7
            and final["tasks"]["c_consumer"]["value"] == 42
            and final["tasks"]["archive"] == {"status": "pending"},
            f"replacement did not finish the transferred domain once: {final}")
    require(case.rows(admissions) == [
        ("a_hold", owner, "complete", "1"),
        ("b_producer", replacement, "complete", "2"),
        ("c_consumer", replacement, "complete", "2"),
    ] and receipt in case.rows(acceptance), "replacement changed original native authority")
    case.effects(("a_hold", "b_producer", "c_consumer"))


OBJECT_SOURCE = """\
from pathlib import Path
from time import monotonic, sleep
from flow_sdk.local import task

def payload():
    return "owned-object:caf\u00e9\U0001f680" * (48 * 1024)

def enter(name):
    with Path(name + ".effect").open("ab") as effects:
        effects.write(b"once\\n")

def wait_for_release(name):
    limit = monotonic() + 45
    while not Path(name).exists():
        assert monotonic() < limit
        sleep(0.02)

@task(output_codec="json")
def a_producer():
    enter("a_producer")
    wait_for_release("release")
    return {"payload": payload(), "rows": [1, None, False, 2.5]}

@task(inputs={"value": "a_producer"})
def b_consumer(value):
    assert value == {"payload": payload(), "rows": [1, None, False, 2.5]}
    enter("b_consumer")
    return len(value["payload"])

@task(output_codec="json")
def c_sibling():
    enter("c_sibling")
    return {"sibling": [True, None], "payload": payload()}
"""
OBJECT_PAYLOAD_CHARS = len("owned-object:caf\u00e9\U0001f680") * 48 * 1024


def object_configuration():
    return {
        "groups": {"pipeline": {"tasks": ["a_producer", "b_consumer", "c_sibling"]}},
        "profiles": {"original": {}, "replacement": {}},
        "domains": {
            "pipeline": {"members": {"groups": [{"name": "pipeline", "scope": "direct"}]},
                         "owner_slot": "original"},
        },
    }


def object_journey(pg):
    """R32-M6-01 owned managed objects through the installed CLI and SDK."""
    from ordinary_objects import check_object

    case = Case(pg, "owned_objects", True)
    case.source.write_text(OBJECT_SOURCE, encoding="utf-8")
    case.set_policy(object_configuration())
    cas = case.cwd / "cas"
    cas.mkdir(mode=0o700)
    flow = pg.flow

    def command(op):
        return [flow, op, case.source, "--postgres", "--artifact-root", cas, "--placement", case.config]

    def operator(op, domain, token=None, worker=None, *, slot=None, retain=False):
        return [flow, "placement-domain", op, domain, "--postgres",
                *(["--token", token] if token is not None else []),
                *(["--worker-incarnation", worker] if worker is not None else []),
                *(["--worker-slot", slot] if slot is not None else []),
                *(["--retain-active"] if retain else [])]

    def inspect(domain):
        return json.loads(case.run("inspect owned object domain", operator("inspect", domain)))

    def sdk(op, domain, *args):
        return json.loads(case.run("SDK placement domain", [
            flow.with_name("python"), "-I", "-c", SDK, op, domain, *args,
        ]))

    admissions = """
        SELECT a.task, a.worker, a.state, s.generation
        FROM flow_native_v1.attempt a
        JOIN flow_native_v1.scheduling_domain_admission s ON s.attempt = a.id
        ORDER BY a.task, a.epoch
    """
    acceptance = "SELECT task, attempt, commit_id, outcome FROM flow_native_v1.acceptance ORDER BY task"
    case.set_policy(object_configuration() | {"prefer": {"a_producer": "original"}})
    case.run("owned objects refuse preference", command("run"), codes=(2,))
    case.set_policy(object_configuration())
    require(not any(cas.iterdir()), "refused owned object run initialized the artifact root")
    with case.live(command("run")) as original:
        try:
            wait_for(case.cwd / "a_producer.effect", original)
            pipeline = inspect("pipeline")
            owner = pipeline["eligible_registered_workers"]["original"]
            replacement = pipeline["eligible_registered_workers"]["replacement"]
            [active] = case.attempts()
            require(active[0] == "a_producer" and active[2] == owner and active[-1] == "active",
                    "original owner did not admit the object producer")
            drained = sdk("drain", "pipeline", pipeline["token"])
            case.run("ordinary handoff waits for the in-flight object task",
                     operator("handoff", "pipeline", drained["token"], replacement), codes=(2,))
            moved = sdk("handoff-retain", "pipeline", drained["token"], replacement)
            require(moved["owner"] == replacement and moved["generation"] == 2 and not moved["draining"],
                    "retained handoff did not publish the replacement generation")
            require(case.attempts() == [active], "domain transfer changed the in-flight object claim")
        finally:
            case.release.touch()
        report = json.loads(case.result("stale owner publishes its admitted object", original, (1,)))
    require(report["tasks"]["b_consumer"] == {"status": "pending"}
            and report["tasks"]["c_sibling"] == {"status": "pending"},
            f"stale owner admitted work under its old grant: {report}")
    blob = check_object(report["tasks"]["a_producer"], "json", cas)
    require(json.loads(blob.read_bytes())["rows"] == [1, None, False, 2.5],
            "accepted object bytes are not the producer's encoded result")
    [receipt] = case.rows(acceptance)
    require(receipt[0] == "a_producer" and receipt[1] == active[1],
            "object result was not accepted once on the original fence")
    require(case.rows(admissions) == [("a_producer", owner, "complete", "1")],
            "stale owner admitted new work")

    # Ordinary drain-first transfer: with no active member, replace the idle
    # incumbent with a fresh incarnation of its slot.
    idle = sdk("drain", "pipeline", moved["token"])
    case.run("refuse the pre-handoff token",
             operator("handoff", "pipeline", drained["token"], slot="replacement"), codes=(2,))
    case.run("refuse a fresh slot that is neither offline nor the incumbent",
             operator("handoff", "pipeline", idle["token"], slot="original"), codes=(2,))
    fresh_grant = sdk("handoff-fresh", "pipeline", idle["token"], "replacement")
    fresh = fresh_grant["owner"]
    require(fresh not in (owner, replacement) and fresh_grant["generation"] == 3
            and fresh_grant["placement_revision"] == 2 and not fresh_grant["draining"],
            "settled fresh handoff did not advance the generation once")
    case.set_policy(object_configuration() | {"expected_revision": 1})
    case.run("refuse resume at the superseded roster revision", command("resume"), codes=(2,))
    case.set_policy(object_configuration() | {"expected_revision": 2})
    final = json.loads(case.run("fresh owner decodes the retained object", command("resume"), codes=(0,)))
    require(final["tasks"]["a_producer"] == report["tasks"]["a_producer"]
            and final["tasks"]["b_consumer"]["value"] == OBJECT_PAYLOAD_CHARS,
            f"consumer did not decode the accepted object: {final}")
    check_object(final["tasks"]["c_sibling"], "json", cas)
    require(case.rows(admissions) == [
        ("a_producer", owner, "complete", "1"),
        ("b_consumer", fresh, "complete", "3"),
        ("c_sibling", fresh, "complete", "3"),
    ], "fresh owner admissions or generations are wrong")
    rows = case.rows(acceptance)
    require(len(rows) == 3 and receipt in rows and len({row[0] for row in rows}) == 3,
            "an object task was accepted more than once")
    case.effects(("a_producer", "b_consumer", "c_sibling"))
    case.source.unlink()
    case.config.unlink()
    require(json.loads(case.inspect()) == final and inspect("pipeline") == fresh_grant,
            "source-free inspection lost the owned object state")
    case.run("no passive copy route for owned object graphs",
             [flow, "recovery-status", "--postgres"], codes=(2,))


def check_passive_restore(case, final, owned, operator, stale_fence_probe):
    pg = case.journey
    source = case.pg
    target = "owned_inactive_copy"
    flow = pg.flow
    old = owned["deployment"]["incarnation"]

    def invoke(db, args, code=0):
        output = pg.command("owned passive restore", args, cwd=case.cwd, env=pg.flow_env(db), code=code)
        if code:
            require(not output, "refusal emitted a successful report")
            return None
        return json.loads(output)

    def recover(db, operation, expected=None, code=0):
        args = [flow, f"recovery-{operation}", "--postgres"]
        if expected is not None:
            args.extend(("--expect-incarnation", expected))
        return invoke(db, args, code)

    def history(db):
        rows = retained_rows(pg, db)
        for table in ("scheduling_domain", "scheduling_domain_member",
                      "scheduling_domain_generation", "scheduling_domain_admission"):
            rows[table] = pg.sql(db, f"""
                SELECT jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t))
                FROM flow_native_v1.{table} t
            """)
        return rows

    inactive = recover(source, "deactivate", old)
    require(not inactive["active"] and inactive["incarnation"] == old,
            "source did not become inactive under its original identity")
    pg.sql("postgres", f"CREATE DATABASE {target}")
    copy_postgres(pg, source, target)
    original = history(source)
    require(history(target) == original, "dump/load changed owned history")
    require(recover(target, "validate", old) == inactive, "original inactive copy was not validated")
    recover(target, "copy", "crossed", code=2)
    original_outcome = pg.sql(target, """
        SELECT outcome FROM flow_native_v1.acceptance WHERE task = 'b_producer'
    """).strip()
    original_policy = pg.sql(target, """
        SELECT encode(snapshot, 'hex') FROM flow_native_v1.placement_policy WHERE revision = 3
    """).strip()
    for corrupt, repair in (
        ("UPDATE flow_native_v1.scheduling_domain_member SET domain = 'archive' WHERE task = 'c_consumer'",
         "UPDATE flow_native_v1.scheduling_domain_member SET domain = 'pipeline' WHERE task = 'c_consumer'"),
        ("UPDATE flow_native_v1.scheduling_domain_admission SET generation = 1 "
         "WHERE attempt = (SELECT id FROM flow_native_v1.attempt WHERE task = 'archive')",
         "UPDATE flow_native_v1.scheduling_domain_admission SET generation = 2 "
         "WHERE attempt = (SELECT id FROM flow_native_v1.attempt WHERE task = 'archive')"),
        ("UPDATE flow_native_v1.acceptance SET outcome = 'sha256:' || repeat('0', 64) "
         "WHERE task = 'b_producer'",
         f"UPDATE flow_native_v1.acceptance SET outcome = '{original_outcome}' WHERE task = 'b_producer'"),
        ("UPDATE flow_native_v1.placement_policy SET snapshot = "
         "(SELECT snapshot FROM flow_native_v1.placement_policy WHERE revision = 2) WHERE revision = 3",
         f"UPDATE flow_native_v1.placement_policy SET snapshot = decode('{original_policy}', 'hex') "
         "WHERE revision = 3"),
    ):
        pg.sql(target, corrupt)
        recover(target, "copy", old, code=2)
        recover(target, "validate", old, code=2)
        invoke(target, operator("inspect", "archive"), code=2)
        pg.sql(target, repair)
    require(history(target) == original, "refused copy changed retained rows")
    staged = recover(target, "copy", old)
    fresh = staged["incarnation"]
    require(fresh != old and staged == {**inactive, "incarnation": fresh, "source_incarnation": old},
            "copy did not get a fresh inactive identity")
    after = history(target)
    for table in ("deployment", "local_preview_v1"):
        require(after[table] == [{**original[table][0], "incarnation": fresh}],
                f"unexpected rekey in {table}")
    require({row["id"] for row in after["deployment_incarnation"]} == {old, fresh},
            "copy did not retain both incarnation identities")
    identity_tables = {"deployment", "local_preview_v1", "deployment_incarnation"}
    require(all(after[key] == original[key] for key in original.keys() - identity_tables),
            "staging changed graph, roster, domain, attempt or receipt history")

    recover(target, "activate", old, code=2)
    recover(target, "activate", fresh, code=2)
    recover(target, "copy", fresh, code=2)
    recover(target, "validate", old, code=2)
    invoke(target, case.cli("resume"), code=2)
    invoke(target, operator("drain", "archive", owned["token"]), code=2)
    crossed = f"{fresh}/{owned['placement_revision']}/archive/{owned['generation']}"
    invoke(target, operator("handoff", "archive", crossed, slot="offline"), code=2)
    case.source.unlink()
    case.config.unlink()
    require(recover(target, "validate", fresh) == {**inactive, "incarnation": fresh}
            and invoke(target, [flow, "inspect", "--postgres"]) == final,
            "source-free task report lost the original completed and held work")
    stopped = invoke(target, operator("inspect", "archive"))
    require(stopped == {**owned, "deployment": {**owned["deployment"], "incarnation": fresh},
                        "active": False, "token": None},
            "source-free domain inspection changed the historical grant or exposed an operator token")
    if stale_fence_probe:
        proof = pg.command("native original-worker refusal", [
            stale_fence_probe, "--ignored", "--exact", "--nocapture",
            "configured_placement::owned_domain::inactive_owned_copy_refuses_original_worker",
        ], env={
            **pg.env,
            "RUSTFLOW_TEST_P21_SOURCE": pg.flow_env(source)["RUSTFLOW_POSTGRES_DSN"],
            "RUSTFLOW_TEST_P21_TARGET": pg.flow_env(target)["RUSTFLOW_POSTGRES_DSN"],
            "RUSTFLOW_TEST_POSTGRES_SOCKET": str(pg.socket_file),
        })
        require("Original owned admission and late publication refused as Inactive" in proof,
                "native original-worker probe did not run")
        print(proof, end="", flush=True)
    require(history(target) == after and history(source) == original,
            "passive reads or refused commands changed original or copied history")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    parser.add_argument("--stale-fence-probe", type=Path, help="exact-cut local_preview_postgres test executable")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--retain-active", action="store_true",
                      help="run only the explicit retained-active handoff journey")
    mode.add_argument("--objects", action="store_true",
                      help="run only the owned managed-object journey")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rf-owned-install-") as directory:
        pg = Journey(Path(directory), shutil.which("docker"))
        pg.install(args.wheel.resolve(strict=True))
        with pg.server(args.image, expected_major=16):
            if args.retain_active:
                retained_journey(pg)
            elif args.objects:
                object_journey(pg)
            else:
                journey(pg, args.stale_fence_probe.resolve(strict=True) if args.stale_fence_probe else None)
    if args.retain_active:
        print("PASS installed PostgreSQL owned domains: retained active claim and stale owner refusal")
    elif args.objects:
        print("PASS installed PostgreSQL owned domains: managed objects across retained and settled handoff")
    else:
        print("PASS installed PostgreSQL owned domains: fresh handoff, held work, and validated inactive copy")


if __name__ == "__main__":
    main()
