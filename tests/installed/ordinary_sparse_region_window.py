"""Exercise a registered sparse time×region input on the ordinary SQLite route."""

import argparse
import json
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from local_preview import ROOT, check_report, require
from ordinary_retry import install_sqlite_venv
from ordinary_weekly_window import BINDING, RETAINED, publication_checks, scalar, seconds

SOURCE = """\
from pathlib import Path
from flow_sdk.local import task

@task
def a_open():
    return False

@task
def b_fold():
    return 16

@task
def c_whole():
    return 23

@task(inputs={"opening": "a_open", "fold": "b_fold", "reference": "c_whole"})
def total(opening, fold, reference):
    assert opening is False and (fold, reference) == (16, 23)
    with Path("consumer-calls").open("a", encoding="utf-8") as log:
        log.write("once\\n")
    return fold + reference
"""
PUBLICATION_SOURCE = SOURCE.replace(
    '@task(inputs={"opening"', '@task(assets=["daily:total", "summary:total"], inputs={"opening"'
).replace(
    "    return fold + reference\n",
    '''    return {
        "civil-day:1730592000": b"week:Nov3",
        "civil-day:1730764800": b"week:Nov5",
        "whole-asset": b"week:whole",
    }
''',
)
SELECTION = {
    "civil": {"asset": "daily:total", "day_start_local_seconds": seconds(2024, 11, 3)},
    "second_day_start_local_seconds": seconds(2024, 11, 5),
    "unpartitioned_asset": "summary:total",
}


def text(value):
    return {"tag": "text", "value": value}


def exercise(root, flow, env, *, baseline=False, publication=None):
    graph, profile = root / "graph.py", root / "window.json"
    registry, declaration = root / "partitions", root / "record.json"
    db, absent, effects = root / "run.sqlite", root / "absent.sqlite", root / "consumer-calls"
    graph.write_text(SOURCE, encoding="utf-8")

    def write(path, value):
        path.write_text(json.dumps(value), encoding="utf-8")
        path.chmod(0o600)

    def call(*args, status=0):
        result = subprocess.run(
            [flow, "mapped", *map(str, args)], cwd=root, env=env, stdin=subprocess.DEVNULL,
            capture_output=True, text=True, timeout=20, check=False,
        )
        require(result.returncode == status if status is not None else result.returncode != 0,
                (args, result.stdout, result.stderr))
        return result

    def refuse(label, result, diagnostic=BINDING):
        require(not result.stdout and diagnostic in result.stderr, (label, result))
        print(f"{label}: {result.stderr.strip()}", flush=True)

    def intent(sequence):
        return f"command:r128:{sequence:032x}"

    def register(sequence, kind, payload):
        write(declaration, {"kind": kind, "payload": payload})
        return json.loads(call("register-partition", registry, declaration, intent(sequence)).stdout)["record_id"]

    def member(utc, region, name, task):
        return {"utc_seconds": utc, "region": region, "input": name, "producer": task}

    start, end = seconds(2024, 10, 30, 4), seconds(2024, 11, 6, 5)
    transition = seconds(2024, 11, 3, 6)
    # Selected region exists at start and the late fold. The early fold has
    # only another region; at start both regions have real, distinct tuples.
    chosen, other = "raw-harbor", "raw-upland"
    opening = member(start, chosen, "opening", "a_open")
    fold = member(transition, chosen, "fold", "b_fold")
    other_open = member(start, other, "other_open", "other_opening")
    missing_fold = member(transition - 3600, chosen, "invented", "invented_fold")
    members = [
        member(start - 3600, chosen, "before", "before_week"),
        opening, fold, member(end, chosen, "after", "after_week"),
        other_open, member(transition - 3600, other, "other_fold", "other_early"),
    ]
    workspace = json.loads(call("init-partitions", registry, intent(1)).stdout)["workspace_id"]
    active_times = sorted({row["utc_seconds"] for row in members})
    membership = register(2, "partition_membership", {
        "axis": "utc_seconds", "value_type": "INT", "previous_revision_id": None,
        "active_values": list(map(scalar, active_times)), "retired_values": [],
    })

    def register_space(sequence, rows):
        return register(sequence, "partition_space", {
            "axes": ["region", "utc_seconds"],
            "members": [
                {"region": text(row["region"]), "utc_seconds": scalar(row["utc_seconds"])}
                for row in sorted(rows, key=lambda row: (row["region"], str(row["utc_seconds"])))
            ],
            "axis_definitions": {"utc_seconds": {"kind": "DYNAMIC", "membership_revision_id": membership}},
        })

    space = register_space(3, members)
    calendar = ROOT / "tests/fixtures/calendar/monthly/America_New_York.tzif"
    side = {"kind": "unpartitioned", "input": "reference", "producer": "c_whole"}
    registered = {"registry": str(registry), "workspace_id": workspace, "space_revision": space}
    original = {
        "version": 1, "consumer": "total", "tzif_hex": calendar.read_bytes().hex(),
        "horizon_start_utc": seconds(2024, 10, 1), "horizon_end_utc": seconds(2024, 12, 1),
        "anchor_local_seconds": seconds(2024, 10, 30), "week_start": "wednesday",
        "members": members, "exact_input": side, "registered_source": registered,
    }
    if baseline:
        # Give the predecessor its understood scalar declaration with one row
        # per UTC instant. The registry reference is still the exact 2D space.
        projected = [{k: v for k, v in row.items() if k != "region"} for row in members if row != other_open]
        write(profile, original | {"members": sorted(projected, key=lambda row: row["utc_seconds"])})
        print(f"retained sparse source: {workspace} {membership} {space}", flush=True)
        refuse("retained scalar path refuses exact registered time×region space",
               call("bind-window", profile, graph, status=None))
        require(not db.exists() and not effects.exists(), root)
        return

    def rename(sequence, source, target):
        def region_space(number, region):
            return register(number, "partition_space", {
                "axes": ["region"], "members": [{"region": text(region)}],
            })

        return register(sequence + 2, "partition_mapping", {
            "source_space_revision_id": region_space(sequence, source),
            "target_space_revision_id": region_space(sequence + 1, target),
            "pairs": [[0, 0]],
        })

    mapping = rename(4, chosen, "service-coast")
    original["registered_region_mapping"] = mapping
    write(profile, original)

    def bind():
        return json.loads(call("bind-window", profile, graph).stdout)

    def pins(bound, key):
        return [arg for field in ("window_pin", key, "exact_input_pin") if field in bound
                for arg in ("--" + field.replace("_", "-"), bound[field])]

    def run(verb, target, bound, *args, status=0):
        return call(verb, profile, graph, "--db", target, *pins(bound, "plan_revision"), *args, status=status)

    def inspect(bound, *, status=0):
        return call("inspect-window", profile, "--db", db, "--incarnation", identity,
                    *pins(bound, "graph_revision"), status=status)

    def state():
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
            return tuple(conn.iterdump())

    bound = bind()
    print("sparse weekly bind:", json.dumps(bound, sort_keys=True), flush=True)
    require(bound["source_space_revision"] == space and bound["membership_revisions"] == {"utc_seconds": membership}
            and bound["registered_region_mapping"] == mapping
            and bound["source_region"] == chosen and bound["target_region"] == "service-coast", bound)
    require(bound["utc_intervals"] == [
        {"start_utc": start, "end_utc": transition, "offset_seconds": -14400},
        {"start_utc": transition, "end_utc": end, "offset_seconds": -18000},
    ], bound)
    required = bound["required_inputs"]
    require(required == [opening | {"source_member": 1}, fold | {"source_member": 2}, side]
            and not bound["execution_authorized"] and "requested_coverage" not in bound, bound)

    if publication:
        graph.write_text(PUBLICATION_SOURCE, encoding="utf-8")
        publish = original | {
            "version": 3, "selected_two_day_publication": SELECTION,
            "publication_month_start_local_seconds": seconds(2024, 11, 1),
        }
        write(profile, publish)
        if publication == "baseline":
            refuse("exact sparse tuples and independent month cannot bind together on predecessor",
                   call("bind-window", profile, graph, status=None))
            require(not list(root.glob("*.sqlite*")) and not effects.exists(), root)
            return
        # Compare the same v3 slots against the existing registered 1D route
        # with identical graph edges and a different input authority.
        one_axis = register(7, "partition_space", {
            "axes": ["utc_seconds"],
            "members": [{"utc_seconds": scalar(row["utc_seconds"])} for row in (opening, fold)],
            "axis_definitions": {"utc_seconds": {"kind": "DYNAMIC", "membership_revision_id": membership}},
        })
        one_dimensional = {k: v for k, v in publish.items() if k != "registered_region_mapping"} | {
            "registered_source": registered | {"space_revision": one_axis},
            "members": [{k: v for k, v in row.items() if k != "region"}
                        for row in (opening, fold)],
        }
        write(profile, one_dimensional)
        control = bind()

        different_rename = rename(8, chosen, "service-docks")
        wrong = rename(11, other, "service-coast")
        changed_rows = [*members, member(end, other, "later", "later_root")]
        changed_space = register_space(14, changed_rows)
        invalid = (
            ("wrong region for these DATA edges", publish | {"registered_region_mapping": wrong}),
            ("missing rename", {k: v for k, v in publish.items() if k != "registered_region_mapping"}),
            ("invented same-hour tuple", publish | {"members": [*members, missing_fold]}),
            ("missing registered tuple", publish | {"members": members[1:]}),
            ("crossed source space", publish | {"registered_source": registered | {"space_revision": changed_space}}),
            ("crossed week anchor", publish | {"anchor_local_seconds": seconds(2024, 11, 6)}),
            ("missing independent month",
             {k: v for k, v in publish.items() if k != "publication_month_start_local_seconds"}),
            ("missing whole DATA binding", publish | {"exact_input": None}),
        )
        alternatives = (
            ("registered rename", publish | {"registered_region_mapping": different_rename}),
            ("registered week evidence", publish | {
                "members": changed_rows, "registered_source": registered | {"space_revision": changed_space},
            }),
        )
        write(profile, publish)
        for label, changed in (
            ("other-region DATA at the same hour", PUBLICATION_SOURCE.replace('"opening": "a_open"',
             '"opening": "other_opening"').replace("def a_open():", "def other_opening():")),
            ("invented DATA at the early fold", PUBLICATION_SOURCE.replace('"fold": "b_fold"',
             '"fold": "invented_fold"').replace("def b_fold():", "def invented_fold():")),
        ):
            graph.write_text(changed, encoding="utf-8")
            refuse(label, call("bind-window", profile, graph, status=None))
        graph.write_text(PUBLICATION_SOURCE, encoding="utf-8")
        native = subprocess.check_output(
            [flow.with_name("python"), "-I", "-c", "from flow_sdk.local import _NATIVE; print(_NATIVE)"],
            cwd=root, env=env, text=True,
        ).strip()
        publication_checks(
            root, graph, profile, publish, bound, control, call, write, refuse, native, env,
            region_keys=("membership_revisions", "registered_region_mapping", "source_region",
                         "target_region", "target_space_revision"),
            invalid_profiles=invalid, alternative_profiles=alternatives,
        )
        return

    alternate = original | {"registered_region_mapping": rename(7, chosen, "service-docks")}
    write(profile, alternate)
    crossed = bind()
    for key in ("graph_revision", "source_space_revision", "exact_input_pin", "required_inputs"):
        require(crossed[key] == bound[key], (key, crossed))
    for key in ("window_pin", "plan_revision", "mapping_relation_revision"):
        require(crossed[key] != bound[key], (key, crossed))
    print("alternative rename pins:", json.dumps({
        key: crossed[key] for key in (
            "registered_region_mapping", "target_region", "target_space_revision",
            "mapping_relation_revision", "window_pin", "plan_revision",
        )
    }, sort_keys=True), flush=True)
    refuse("crossed registered rename pin", run("run-window", absent, bound, status=None))
    wrong = rename(10, other, "service-coast")
    empty = rename(13, "raw-absent", "service-coast")
    new_space = register_space(16, [*members, missing_fold])
    for label, invalid, diagnostic in (
        ("wrong region for these graph edges", original | {"registered_region_mapping": wrong}, BINDING),
        ("no registered tuples for mapped region", original | {"registered_region_mapping": empty}, BINDING),
        ("missing rename", {k: v for k, v in original.items() if k != "registered_region_mapping"}, BINDING),
        ("unregistered rename", original | {
            "registered_region_mapping": mapping[: mapping.rindex(":") + 1] + "0" * 64,
        }, "ASSET_RECORD_NOT_FOUND"),
        ("missing registered space", original | {"registered_source": None}, BINDING),
        ("crossed registered space", original | {
            "registered_source": registered | {"space_revision": new_space},
        }, BINDING),
        ("missing exact registered tuple", original | {"members": members[1:]}, BINDING),
        ("missing combination cannot be synthesized", original | {"members": [*members, missing_fold]}, BINDING),
        ("missing whole input", original | {"exact_input": None}, BINDING),
        ("sparse v3 requires a publication month",
         original | {"version": 3, "selected_two_day_publication": SELECTION}, BINDING),
        ("legacy mixed publication cannot take sparse input",
         original | {"version": 2, "selected_mixed_publication": {
             "civil": SELECTION["civil"], "unpartitioned_asset": SELECTION["unpartitioned_asset"],
         }}, BINDING),
    ):
        write(profile, invalid)
        refuse(label, run("run-window", absent, bound, status=None), diagnostic)
    write(profile, original)
    graph.write_text(SOURCE + "\n@task\ndef other_opening(): raise AssertionError\n", encoding="utf-8")
    refuse("unselected same-hour producer cannot be admitted as an extra root",
           run("run-window", absent, bound, status=None))
    graph.write_text(SOURCE.replace('"opening": "a_open"', '"opening": "other_opening"')
                     .replace("def a_open():", "def other_opening():"), encoding="utf-8")
    refuse("same-hour other-region DATA substitution", call("bind-window", profile, graph, status=None))
    graph.write_text(SOURCE.replace('"fold": "b_fold"', '"fold": "invented_fold"')
                     .replace("def b_fold():", "def invented_fold():"), encoding="utf-8")
    refuse("missing sparse combination as DATA", call("bind-window", profile, graph, status=None))
    graph.write_text(SOURCE, encoding="utf-8")
    refuse("missing whole-input pin", run("run-window", absent, {
        k: v for k, v in bound.items() if k != "exact_input_pin"
    }, status=None))
    require(not list(root.glob("*.sqlite*")) and not effects.exists(), root)

    run("run-window", db, bound, "--max-attempts", 1, status=1)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        identity, = conn.execute("SELECT incarnation FROM deployment").fetchone()
        first, = conn.execute("SELECT task, id, revision, epoch, state FROM attempt").fetchall()
    stopped = json.loads(inspect(bound).stdout)
    opening_receipt = stopped["output_evidence"]["opening"]
    require(opening_receipt
            and first == ("a_open", opening_receipt["fence"]["attempt"], bound["plan_revision"], 1, "accepted")
            and stopped["output_evidence"] == {
                "opening": opening_receipt, "fold": None, "reference": None,
            }, stopped)
    print("original receipt before resume:", json.dumps(opening_receipt, sort_keys=True), flush=True)
    saved = state()
    write(profile, alternate)
    refuse("valid alternative cannot resume original run",
           run("resume-window", db, crossed, status=None), RETAINED)
    refuse("valid alternative cannot inspect original run", inspect(crossed, status=None))
    write(profile, original)
    require(state() == saved and not effects.exists() and json.loads(inspect(bound).stdout) == stopped, stopped)

    done = run("resume-window", db, bound)
    check_report(done.stdout, {
        "a_open": ("succeeded", False), "b_fold": ("succeeded", 16),
        "c_whole": ("succeeded", 23), "total": ("succeeded", 39),
    })
    require(run("resume-window", db, bound).stdout == done.stdout, done)
    settled = state()
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        attempts = conn.execute("SELECT task, id, revision, epoch, state FROM attempt ORDER BY task").fetchall()
        commits = dict(conn.execute("SELECT task, commit_id FROM accepted WHERE succeeded"))
    require(attempts[0] == first and [row[0] for row in attempts] == ["a_open", "b_fold", "c_whole", "total"]
            and all(row[2:] == (bound["plan_revision"], 1, "accepted") for row in attempts), attempts)
    require(effects.read_text(encoding="utf-8") == "once\n", effects)
    graph.rename(root / "offline.py")
    after = json.loads(inspect(bound).stdout)
    require(after["required_inputs"] == required and after["output_evidence"]["opening"] == opening_receipt
            and {key: receipt["commit"] for key, receipt in after["output_evidence"].items()}
            == {row["input"]: commits[row["producer"]] for row in required}, after)
    offline_registry = registry.rename(root / "offline-registry")
    refuse("stopped inspection requires exact registered evidence", inspect(bound, status=None), "STORAGE_IO")
    offline_registry.rename(registry)
    require(json.loads(inspect(bound).stdout) == after and state() == settled, after)
    print("sparse weekly stopped evidence:", json.dumps(after, sort_keys=True), flush=True)
    print("sparse ordinary SQLite window and exact original receipts passed", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--baseline", action="store_true")
    mode.add_argument("--publication", choices=("baseline", "candidate"))
    args = parser.parse_args()
    with TemporaryDirectory(prefix="rf-ordinary-sparse-") as temp:
        root = Path(temp)
        flow, environment = install_sqlite_venv(root, args.wheel.resolve(strict=True))
        exercise(root, flow, environment, baseline=args.baseline, publication=args.publication)
