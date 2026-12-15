"""Bind a registered Wednesday-start week and resume exact ordinary DATA receipts."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import subprocess
from tempfile import TemporaryDirectory

from local_preview import ROOT, require
from ordinary_retry import install_sqlite_venv


SOURCE = """\
from pathlib import Path
from flow_sdk.local import task

@task
def a_open():
    return False

@task
def b_fold_early():
    return 15

@task
def c_fold_late():
    return 16

@task
def d_reference():
    return 23

@task(inputs={"opening": "a_open", "early": "b_fold_early",
              "late": "c_fold_late", "reference": "d_reference"})
def total(opening, early, late, reference):
    assert opening is False and (early, late, reference) == (15, 16, 23)
    with Path("consumer-calls").open("a") as log:
        log.write("once\\n")
    return early + late + reference
"""
BINDING = "ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH"


def seconds(year, month, day, hour=0):
    return int(datetime(year, month, day, hour, tzinfo=timezone.utc).timestamp())


def scalar(value):
    return {"tag": "int", "decimal": str(value)}


def exercise(root, flow, environment, *, baseline=False):
    graph = root / "graph.py"
    profile = root / "window.json"
    declaration = root / "registry.json"
    registry = root / "partitions"
    db = root / "original.sqlite"
    absent = root / "must-not-create.sqlite"
    graph.write_text(SOURCE, encoding="utf-8")

    def write(path, value):
        path.write_text(json.dumps(value), encoding="utf-8")
        path.chmod(0o600)

    def call(*args, status=0):
        result = subprocess.run(
            [str(flow), "mapped", *map(str, args)], cwd=root, env=environment,
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20, check=False,
        )
        require(result.returncode == status if status is not None else result.returncode != 0,
                f"{args}: {result.stdout}{result.stderr}")
        return result

    def refuse(label, result, diagnostic):
        require(not result.stdout and diagnostic in result.stderr, result)
        print(f"{label}: {result.stderr.strip()}", flush=True)

    def intent(sequence):
        return f"command:r128:{sequence:032x}"

    def register(sequence, kind, payload):
        write(declaration, {"kind": kind, "payload": payload})
        return json.loads(call("register-partition", registry, declaration, intent(sequence)).stdout)["record_id"]

    def register_space(sequence, members, *, previous=None, retained=()):
        active = {row["utc_seconds"] for row in (*retained, *members)}
        # Active in the axis but absent from the sparse space.
        active.add(seconds(2024, 11, 1, 12))
        membership = register(sequence, "partition_membership", {
            "axis": "utc_seconds", "value_type": "INT", "previous_revision_id": previous,
            "active_values": [scalar(value) for value in sorted(active)], "retired_values": [],
        })
        space = register(sequence + 1, "partition_space", {
            "axes": ["utc_seconds"],
            "members": [{"utc_seconds": scalar(row["utc_seconds"])} for row in members],
            "axis_definitions": {
                "utc_seconds": {"kind": "DYNAMIC", "membership_revision_id": membership},
            },
        })
        return membership, space

    def member(utc, name, task):
        return {"utc_seconds": utc, "input": name, "producer": task}

    def state():
        with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
            identity, = conn.execute("SELECT incarnation FROM deployment").fetchone()
            attempts = conn.execute(
                "SELECT task, id, revision, epoch, state FROM attempt ORDER BY task, epoch"
            ).fetchall()
            accepted = dict(conn.execute("SELECT task, commit_id FROM accepted WHERE succeeded"))
        return identity, attempts, accepted

    def run(verb, target, pin, *args, status=0, exact=True):
        extra = ["--exact-input-pin", pin["exact_input_pin"]] if exact else []
        return call(verb, profile, graph, "--db", target, "--window-pin", pin["window_pin"],
                    "--plan-revision", pin["plan_revision"], *extra, *args, status=status)

    def inspect(pin, *, status=0):
        return call("inspect-window", profile, "--db", db, "--incarnation", identity,
                    "--window-pin", pin["window_pin"], "--graph-revision", pin["graph_revision"],
                    "--exact-input-pin", pin["exact_input_pin"], status=status)

    utc_start, utc_end = seconds(2024, 10, 30, 4), seconds(2024, 11, 6, 5)
    transition = seconds(2024, 11, 3, 6)
    members = [
        member(utc_start - 3600, "before", "before_week"),
        member(utc_start, "opening", "a_open"),
        member(transition - 3600, "early", "b_fold_early"),
        member(transition, "late", "c_fold_late"),
        member(utc_end, "after", "after_week"),
    ]
    expected_edges = {row["input"]: row["producer"] for row in members[1:-1]} | {
        "reference": "d_reference",
    }
    workspace = json.loads(call("init-partitions", registry, intent(1)).stdout)["workspace_id"]
    membership, space = register_space(2, members)
    calendar = ROOT / "tests/fixtures/calendar/monthly/America_New_York.tzif"
    side = {"kind": "unpartitioned", "input": "reference", "producer": "d_reference"}
    original = {
        "version": 1, "consumer": "total", "tzif_hex": calendar.read_bytes().hex(),
        "horizon_start_utc": seconds(2024, 10, 1), "horizon_end_utc": seconds(2024, 12, 1),
        "anchor_local_seconds": seconds(2024, 10, 30), "week_start": "wednesday",
        "members": members, "exact_input": side,
        "registered_source": {"registry": str(registry), "workspace_id": workspace, "space_revision": space},
    }
    write(profile, original)
    if baseline:
        refuse("retained native cannot bind declared week",
               call("bind-window", profile, graph, status=None), "INVALID_RECOVERY_CONFIG")
        require(not db.exists(), db)
        return

    bound = json.loads(call("bind-window", profile, graph).stdout)
    require(bound["week_start"] == "wednesday", bound)
    require(bound["window_start_local"] == seconds(2024, 10, 30)
            and bound["window_end_local"] == seconds(2024, 11, 6), bound)
    require(bound["utc_intervals"] == [
        {"start_utc": utc_start, "end_utc": transition, "offset_seconds": -14400},
        {"start_utc": transition, "end_utc": utc_end, "offset_seconds": -18000},
    ], bound)
    require(utc_end - utc_start == 169 * 3600, bound)
    require([{k: row[k] for k in members[0]} for row in bound["required_inputs"][:-1]]
            == members[1:-1], bound)
    require(bound["required_inputs"][-1] == side and bound["exact_input"] == {"binding": side}, bound)
    require(not bound["execution_authorized"] and "requested_coverage" not in bound, bound)
    require(bound["membership_revision"] == membership and bound["source_space_revision"] == space, bound)
    print("weekly bind:", json.dumps(bound, sort_keys=True), flush=True)

    for change, diagnostic in (
        ({"week_start": "monday"}, "INVALID_ORDINARY_MONTHLY_WINDOW"),
        ({"preceding_months": 0}, "INVALID_ORDINARY_MONTHLY_WINDOW"),
        ({"exact_input": None}, BINDING),
        ({"version": 3, "selected_two_day_publication": {
            "civil": {"asset": "daily", "day_start_local_seconds": seconds(2024, 10, 31)},
            "second_day_start_local_seconds": seconds(2024, 11, 1), "unpartitioned_asset": "whole",
        }}, BINDING),
    ):
        write(profile, original | change)
        refuse(f"invalid weekly profile {list(change)}",
               run("run-window", absent, bound, status=None), diagnostic)
    write(profile, original | {
        "registered_source": None,
        "members": [members[0], members[1] | {"utc_seconds": utc_start + 60}, *members[2:]],
    })
    refuse("non-hourly slot inside week", call("bind-window", profile, graph, status=None),
           "INVALID_ORDINARY_MONTHLY_WINDOW")
    write(profile, original)
    refuse("missing exact pin", run("run-window", absent, bound, status=None, exact=False), BINDING)
    graph.write_text(SOURCE.replace("@task(inputs=", "@task\ndef after_week():\n    return 99\n\n@task(inputs=")
                     .replace('"reference": "d_reference"})', '"reference": "d_reference", "after": "after_week"})')
                     .replace("late, reference):", "late, reference, after):"), encoding="utf-8")
    refuse("exclusive-end slot as a DATA edge", run("run-window", absent, bound, status=None), BINDING)
    graph.write_text(SOURCE, encoding="utf-8")
    require(not absent.exists(), absent)

    run("run-window", db, bound, "--max-attempts", 1, status=1)
    identity, first_attempts, first_commits = state()
    stopped = json.loads(inspect(bound).stdout)
    opening = stopped["output_evidence"]["opening"]
    require(first_commits == {"a_open": opening["commit"]}, stopped)
    require(stopped["output_evidence"] == dict.fromkeys(expected_edges) | {"opening": opening}, stopped)
    require([row[0] for row in first_attempts] == ["a_open"], first_attempts)

    # A genuine successor week with the same ordinary graph and independent
    # side input must not reopen or widen the stopped run.
    later = [row | {"utc_seconds": row["utc_seconds"] + utc_end - utc_start} for row in members]
    next_membership, next_space = register_space(4, later, previous=membership, retained=members)
    successor = original | {
        "anchor_local_seconds": seconds(2024, 11, 6), "members": later,
        "registered_source": original["registered_source"] | {"space_revision": next_space},
    }
    write(profile, successor | {"members": members})
    refuse("crossed registered space", call("bind-window", profile, graph, status=None), BINDING)
    write(profile, successor)
    next_bound = json.loads(call("bind-window", profile, graph).stdout)
    require(next_bound["membership_revision"] == next_membership, next_bound)
    for key in ("graph_revision", "exact_input_pin"):
        require(next_bound[key] == bound[key], next_bound)
    for key in ("window_pin", "plan_revision", "mapping_relation_revision"):
        require(next_bound[key] != bound[key], next_bound)
    refuse("crossed week pin", run("run-window", absent, bound, status=None), BINDING)
    refuse("crossed plan pin", run("run-window", absent,
                                   next_bound | {"plan_revision": bound["plan_revision"]}, status=None), BINDING)
    refuse("successor resume on original DB", run("resume-window", db, next_bound, status=None),
           "resume plan does not match the retained ordinary DAG")
    refuse("successor stopped read on original DB", inspect(next_bound, status=None), BINDING)
    require(state() == (identity, first_attempts, first_commits) and not absent.exists(), state())

    write(profile, original)
    require(json.loads(inspect(bound).stdout) == stopped, "registration changed the original stopped evidence")
    finished = run("resume-window", db, bound)
    settled = state()
    require(settled[0] == identity and settled[1][:1] == first_attempts, settled)
    require([row[0] for row in settled[1]] == sorted([*expected_edges.values(), "total"]), settled)
    require(all(row[2] == bound["plan_revision"] for row in settled[1]), settled)
    require(run("resume-window", db, bound).stdout == finished.stdout, "settled resume changed the run report")
    require((root / "consumer-calls").read_text(encoding="utf-8") == "once\n", settled)
    graph.rename(root / "offline.py")
    after = json.loads(inspect(bound).stdout)
    require(after["required_inputs"] == bound["required_inputs"] and after["membership_revision"] == membership, after)
    require(after["output_evidence"]["opening"] == opening, after)
    require({name: receipt["commit"] for name, receipt in after["output_evidence"].items()}
            == {name: settled[2][task] for name, task in expected_edges.items()}, after)
    registry.rename(root / "offline-registry")
    refuse("missing registered evidence", inspect(bound, status=None), "STORAGE_IO")
    (root / "offline-registry").rename(registry)
    require(json.loads(inspect(bound).stdout) == after and state() == settled, "stopped reads changed the run")
    print("weekly stopped evidence:", json.dumps(after, sort_keys=True), flush=True)
    print("stock SQLite weekly DATA window and original receipts passed", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--baseline", action="store_true")
    args = parser.parse_args()
    with TemporaryDirectory(prefix="rf-ordinary-week-") as temp:
        root = Path(temp)
        flow, env = install_sqlite_venv(root, args.wheel.resolve(strict=True))
        exercise(root, flow, env, baseline=args.baseline)
