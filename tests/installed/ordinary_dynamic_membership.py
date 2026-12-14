"""Resume an ordinary SQLite month across native addition, retirement and reintroduction."""

import argparse
import json
from pathlib import Path
import sqlite3
import subprocess
from tempfile import TemporaryDirectory

from local_preview import ROOT, require
from ordinary_retry import install_sqlite_venv


PRODUCERS = """\
from flow_sdk.local import task

@task
def a_leap():
    return False
"""
SPRING = """\
@task
def b_spring():
    return None
"""
ADDED = """\
@task
def c_added():
    return 17
"""
CONSUMER = """\
@task(inputs={"leap": "a_leap", "spring": "b_spring"})
def total(leap, spring):
    assert leap is False and spring is None
    return 1
"""
EXPANDED_CONSUMER = """\
@task(inputs={"leap": "a_leap", "spring": "b_spring", "added": "c_added"})
def total(leap, spring, added):
    assert leap is False and spring is None and added == 17
    return 2
"""
RETIRED_CONSUMER = """\
@task(inputs={"leap": "a_leap", "added": "c_added"})
def total(leap, added):
    assert leap is False and added == 17
    return 3
"""


def exercise(root, flow, environment):
    registry = root / "partitions"
    declaration = root / "declaration.json"
    profile = root / "window.json"
    graph = root / "graph.py"
    fresh_graph = root / "expanded.py"
    original_db = root / "original.sqlite"
    fresh_db = root / "fresh.sqlite"
    graph.write_text(PRODUCERS + SPRING + CONSUMER, encoding="utf-8")
    fresh_graph.write_text(PRODUCERS + SPRING + ADDED + EXPANDED_CONSUMER, encoding="utf-8")
    old_members = [
        {"utc_seconds": 1709182800, "input": "leap", "producer": "a_leap"},
        {"utc_seconds": 1710046800, "input": "spring", "producer": "b_spring"},
    ]
    new_members = [*old_members, {"utc_seconds": 1710129600, "input": "added", "producer": "c_added"}]
    # The dynamic axis admits this coordinate, but no sparse space registers a tuple for it.
    sparse_gap = 1710216000

    def invoke(*args, status=0):
        result = subprocess.run(
            [str(flow), *map(str, args)], cwd=root, env=environment, stdin=subprocess.DEVNULL,
            capture_output=True, text=True, timeout=20, check=False,
        )
        require(result.returncode == status if status is not None else result.returncode != 0,
                f"{args}: {result.stdout}{result.stderr}")
        return result

    def report(*args):
        return json.loads(invoke("mapped", *args).stdout)

    def write(path, value):
        path.write_text(json.dumps(value), encoding="utf-8")
        path.chmod(0o600)

    def intent(sequence):
        return f"command:r128:{sequence:032x}"

    def scalar(seconds):
        return {"tag": "int", "decimal": str(seconds)}

    def register(kind, payload, sequence, *, status=0):
        write(declaration, {"kind": kind, "payload": payload})
        result = invoke("mapped", "register-partition", registry, declaration, intent(sequence), status=status)
        return json.loads(result.stdout)["record_id"] if status == 0 else result

    def membership(members, previous, *, retired=()):
        return {
            "axis": "utc_seconds", "value_type": "INT", "previous_revision_id": previous,
            "active_values": [scalar(n) for n in sorted(
                [row["utc_seconds"] for row in members] + [sparse_gap],
            )],
            "retired_values": [scalar(n) for n in retired],
        }

    def space(membership_id, members):
        return {
            "axes": ["utc_seconds"],
            "members": [{"utc_seconds": scalar(row["utc_seconds"])} for row in members],
            "axis_definitions": {
                "utc_seconds": {"kind": "DYNAMIC", "membership_revision_id": membership_id},
            },
        }

    def run(verb, db, source, binding, *args, status=0):
        return invoke(
            "mapped", verb, profile, source, "--db", db, "--window-pin", binding["window_pin"],
            "--plan-revision", binding["plan_revision"], *args, status=status,
        )

    def inspect(db, identity, binding):
        return report("inspect-window", profile, "--db", db, "--incarnation", identity,
                      "--window-pin", binding["window_pin"], "--graph-revision", binding["graph_revision"])

    def state(db):
        with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
            identity, = conn.execute("SELECT incarnation FROM deployment").fetchone()
            attempts = conn.execute(
                "SELECT task, id, revision, epoch FROM attempt ORDER BY task, epoch"
            ).fetchall()
            accepted = dict(conn.execute("SELECT task, commit_id FROM accepted WHERE succeeded"))
        return identity, attempts, accepted

    workspace = report("init-partitions", registry, intent(1))["workspace_id"]
    old_membership = register("partition_membership", membership(old_members, None), 2)
    old_space = register("partition_space", space(old_membership, old_members), 3)
    # A coordinate cannot appear in a registered sparse space before it is admitted by the axis.
    refused = register("partition_space", space(old_membership, new_members), 4, status=None)
    require("PARTITION_AXIS_VALUE_NOT_DECLARED" in refused.stderr, refused.stderr)
    calendar = ROOT / "tests/fixtures/calendar/monthly/America_New_York.tzif"
    old_profile = {
        "version": 1, "consumer": "total", "tzif_hex": calendar.read_bytes().hex(),
        "horizon_start_utc": 1672531200, "horizon_end_utc": 1735689600,
        "anchor_local_seconds": 1709251200, "preceding_months": 1, "members": old_members,
        "registered_source": {"registry": str(registry), "workspace_id": workspace, "space_revision": old_space},
    }
    write(profile, old_profile)
    original = report("bind-window", profile, graph)
    require(original["membership_revision"] == old_membership, original)
    require(original["source_space_revision"] == old_space, original)
    run("run-window", original_db, graph, original, "--max-attempts", 1, status=1)
    identity, initial_attempts, accepted = state(original_db)
    stopped = inspect(original_db, identity, original)
    leap = stopped["output_evidence"]["leap"]
    require(accepted == {"a_leap": leap["commit"]}, stopped)
    require(stopped["output_evidence"] == {"leap": leap, "spring": None}, stopped)
    write(profile, {key: value for key, value in old_profile.items() if key != "registered_source"})
    inline = report("bind-window", profile, graph)
    require(inline["graph_revision"] == original["graph_revision"], inline)
    require(inline["window_pin"] != original["window_pin"], inline)
    wrong = run("resume-window", original_db, graph, inline, status=None)
    require("resume plan does not match the retained ordinary DAG" in wrong.stderr, wrong.stderr)
    require(state(original_db) == (identity, initial_attempts, accepted), "inline profile reached a claim")
    write(profile, old_profile)

    new_membership = register("partition_membership", membership(new_members, old_membership), 5)
    new_space = register("partition_space", space(new_membership, new_members), 6)
    require(inspect(original_db, identity, original) == stopped, "a later registration changed old evidence")
    new_profile = old_profile | {
        "members": new_members,
        "registered_source": old_profile["registered_source"] | {"space_revision": new_space},
    }
    write(profile, new_profile | {"members": old_members})
    wrong = invoke("mapped", "bind-window", profile, graph, status=None)
    require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr, wrong.stderr)
    write(profile, new_profile)
    fresh = report("bind-window", profile, fresh_graph)
    require(fresh["source_space_revision"] == new_space and fresh["membership_revision"] == new_membership, fresh)
    require(fresh["mapping_relation_revision"] != original["mapping_relation_revision"], fresh)
    require({row["utc_seconds"] for row in fresh["required_inputs"]} ==
            {row["utc_seconds"] for row in new_members}, fresh)
    wrong = run("resume-window", original_db, fresh_graph, fresh, status=None)
    require("resume plan does not match the retained ordinary DAG" in wrong.stderr, wrong.stderr)
    require(state(original_db) == (identity, initial_attempts, accepted), "successor reached an old run claim")

    run("run-window", fresh_db, fresh_graph, fresh)
    fresh_state = state(fresh_db)
    fresh_identity, fresh_attempts, fresh_accepted = fresh_state
    require(fresh_identity != identity, fresh_identity)
    require([row[0] for row in fresh_attempts] == ["a_leap", "b_spring", "c_added", "total"], fresh_attempts)
    require(all(row[2] == fresh["plan_revision"] for row in fresh_attempts), fresh_attempts)
    now = inspect(fresh_db, fresh_identity, fresh)
    require(set(now["output_evidence"]) == {"leap", "spring", "added"}, now)
    require(now["output_evidence"]["added"]["commit"] == fresh_accepted["c_added"], now)
    require(now["output_evidence"]["leap"] != leap, now)

    retired_members = [row for row in new_members if row["input"] != "spring"]
    spring_coordinate = old_members[1]["utc_seconds"]
    refused = register("partition_membership", membership(retired_members, new_membership), 7, status=None)
    require("PARTITION_MEMBERSHIP_HISTORY_LOST" in refused.stderr, refused.stderr)
    retired_membership = register(
        "partition_membership", membership(retired_members, new_membership, retired=[spring_coordinate]), 8,
    )
    refused = register("partition_space", space(retired_membership, new_members), 9, status=None)
    require("RETIRED_PARTITION_AXIS_VALUE" in refused.stderr, refused.stderr)
    retired_space = register("partition_space", space(retired_membership, retired_members), 10)
    retired_profile = old_profile | {
        "members": retired_members,
        "registered_source": old_profile["registered_source"] | {"space_revision": retired_space},
    }
    write(profile, retired_profile)
    retired_graph = root / "retired.py"
    retired_graph.write_text(PRODUCERS + ADDED + RETIRED_CONSUMER, encoding="utf-8")
    retired = report("bind-window", profile, retired_graph)
    require(retired["membership_revision"] == retired_membership and
            retired["source_space_revision"] == retired_space, retired)
    require({row["input"] for row in retired["required_inputs"]} == {"leap", "added"}, retired)
    retired_db = root / "retired.sqlite"
    run("run-window", retired_db, retired_graph, retired)
    retired_graph.rename(root / "offline-retired")
    retired_state = state(retired_db)
    require([row[0] for row in retired_state[1]] == ["a_leap", "c_added", "total"], retired_state)
    retired_report = inspect(retired_db, retired_state[0], retired)
    require(set(retired_report["output_evidence"]) == {"leap", "added"}, retired_report)

    # The original still needs Spring and can accept it under its original revision.
    write(profile, old_profile)
    require(inspect(original_db, identity, original) == stopped and
            state(original_db) == (identity, initial_attempts, accepted), "retirement changed the stopped run")
    run("resume-window", original_db, graph, original, "--max-attempts", 1, status=1)
    partial_state = state(original_db)
    require([row[0] for row in partial_state[1]] == ["a_leap", "b_spring"], partial_state)
    partial = inspect(original_db, identity, original)
    require(partial["output_evidence"]["leap"] == leap, partial)
    spring = partial["output_evidence"]["spring"]
    require(spring["commit"] == partial_state[2]["b_spring"] and
            spring["fence"]["invocation"]["revision"] == original["plan_revision"], partial)

    reintroduced_membership = register("partition_membership", membership(new_members, retired_membership), 11)
    reintroduced_space = register("partition_space", space(reintroduced_membership, new_members), 12)
    require(len({old_membership, new_membership, retired_membership, reintroduced_membership}) == 4,
            "reintroduction reused a membership revision")
    require(inspect(original_db, identity, original) == partial, "reintroduction changed original stopped evidence")
    reintroduced_profile = new_profile | {
        "registered_source": new_profile["registered_source"] | {"space_revision": reintroduced_space},
    }
    write(profile, reintroduced_profile)
    reintroduced = report("bind-window", profile, fresh_graph)
    require(reintroduced["membership_revision"] == reintroduced_membership and
            reintroduced["source_space_revision"] == reintroduced_space, reintroduced)
    require(reintroduced["required_inputs"] == fresh["required_inputs"] and
            reintroduced["graph_revision"] == fresh["graph_revision"], reintroduced)
    for field in ("source_space_revision", "mapping_relation_revision", "window_pin", "plan_revision"):
        require(reintroduced[field] != fresh[field], (field, reintroduced))
    wrong = run("resume-window", fresh_db, fresh_graph, reintroduced, status=None)
    require("resume plan does not match the retained ordinary DAG" in wrong.stderr, wrong.stderr)
    require(state(fresh_db) == fresh_state, "reintroduction reached a claim on the additive run")
    reintroduced_db = root / "reintroduced.sqlite"
    run("run-window", reintroduced_db, fresh_graph, reintroduced)
    fresh_graph.rename(root / "offline-expanded")
    reintroduced_identity, reintroduced_attempts, reintroduced_accepted = state(reintroduced_db)
    require([row[0] for row in reintroduced_attempts] == ["a_leap", "b_spring", "c_added", "total"],
            reintroduced_attempts)
    require(all(row[2] == reintroduced["plan_revision"] for row in reintroduced_attempts), reintroduced_attempts)
    reintroduced_report = inspect(reintroduced_db, reintroduced_identity, reintroduced)
    reintroduced_spring = reintroduced_report["output_evidence"]["spring"]
    require(reintroduced_spring["commit"] == reintroduced_accepted["b_spring"] and
            reintroduced_spring["fence"]["invocation"]["revision"] == reintroduced["plan_revision"],
            reintroduced_report)
    require(reintroduced_spring not in (spring, now["output_evidence"]["spring"]), reintroduced_report)

    write(profile, retired_profile)
    require(inspect(retired_db, retired_state[0], retired) == retired_report and state(retired_db) == retired_state,
            "reintroduction changed the retired run")
    write(profile, new_profile)
    require(inspect(fresh_db, fresh_identity, fresh) == now and state(fresh_db) == fresh_state,
            "reintroduction changed the additive run")
    write(profile, old_profile)
    require(state(original_db) == partial_state, "the other runs changed original attempts or receipts")
    run("resume-window", original_db, graph, original)
    original_state = state(original_db)
    require(original_state[0] == identity and original_state[1][:2] == partial_state[1], original_state)
    require([row[0] for row in original_state[1]] == ["a_leap", "b_spring", "total"], original_state)
    graph.rename(root / "offline-original")
    reopened = inspect(original_db, identity, original)
    require(reopened == partial and not reopened["execution_authorized"], reopened)
    print("stock SQLite registered membership addition, retirement and reintroduction passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="rf-ordinary-dynamic-") as temp:
        root = Path(temp)
        flow, env = install_sqlite_venv(root, args.wheel.resolve(strict=True))
        exercise(root, flow, env)
