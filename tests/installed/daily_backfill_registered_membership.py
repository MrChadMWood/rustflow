"""Keep an admitted sparse SQLite campaign pinned across retirement and reintroduction."""

import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
from tempfile import TemporaryDirectory

from daily_backfill_campaign import private, restore_and_inspect, write_source
from local_preview import require
from ordinary_retry import install_sqlite_venv


def exercise(root, flow, environment):
    registry = root / "registry"
    days = [20_000, 20_002, 20_003, 20_004]
    retired_days = [day for day in days if day != 20_002]
    gap = 20_001
    payloads = {
        20_000: [("order", 1)],
        20_002: [("order", 2)],
        20_003: [("order", 2)],
        20_004: [],
    }

    def run(*args, refused=False):
        result = subprocess.run(
            [flow, *map(str, args)], cwd=root, env=environment, stdin=subprocess.DEVNULL,
            capture_output=True, text=True, timeout=30, check=False,
        )
        if refused:
            require(result.returncode != 0 and not result.stdout, (args, result.stdout, result.stderr))
            return result.stderr
        require(result.returncode == 0, (args, result.stdout, result.stderr))
        return json.loads(result.stdout)

    def intent(sequence):
        return f"command:r128:{sequence:032x}"

    def scalar(day):
        return {"tag": "int", "decimal": str(day)}

    def register(kind, payload, sequence, *, refused=False):
        declaration = root / f"declaration-{sequence}.json"
        private(declaration, json.dumps({"kind": kind, "payload": payload}).encode())
        result = run("mapped", "register-partition", registry, declaration, intent(sequence), refused=refused)
        return result if refused else result["record_id"]

    def membership(selected, previous, sequence, *, retired=()):
        return register("partition_membership", {
            "axis": "utc_day", "value_type": "INT", "previous_revision_id": previous,
            "active_values": [scalar(day) for day in sorted([*selected, gap])],
            "retired_values": [scalar(day) for day in retired],
        }, sequence)

    def space(membership_id, selected, sequence, *, refused=False):
        return register("partition_space", {
            "axes": ["utc_day"],
            "axis_definitions": {"utc_day": {"kind": "DYNAMIC", "membership_revision_id": membership_id}},
            # Native partition coordinates sort by canonical scalar bytes.
            "members": [{"utc_day": scalar(day)} for day in sorted(selected, key=str)],
        }, sequence, refused=refused)

    workspace_id = run("mapped", "init-partitions", registry, intent(1))["workspace_id"]

    def provision(name, selected, space_revision):
        workspace = root / name
        source = root / f"{name}-source"
        target = root / f"{name}-target.sqlite"
        profile = root / f"{name}.json"
        deployment = run("capture", "init", workspace)
        identity = run("backfill", "init-target", target)["identity"]
        settings = {
            "workspace": str(workspace), "source": str(source), "target_path": str(target),
            "destination_identity": identity,
            "target_scope": {
                "namespace": deployment["namespace"], "consumer": "registered-backfill",
                "target": name, "target_incarnation": "original", "generation": 1,
            },
            "campaign": {
                "version": 2, "name": name, "first_day": selected[0], "last_day": selected[-1],
                "source_snapshot": write_source(source, selected, [payloads[day] for day in selected]),
                "reprocessing": "all_selected", "ordering": "previous_selected_day_from_scope_origin",
                "registered_source": {
                    "registry": str(registry), "workspace_id": workspace_id, "space_revision": space_revision,
                },
                "admission": {
                    "request_page_days": 2, "max_active_fetches": 2, "max_unsettled_stage_days": 3,
                    "max_stage_bytes_per_day": 4096, "max_unsettled_stage_bytes": 12288,
                },
            },
        }
        private(profile, json.dumps(settings).encode())
        require(run("backfill", "provision", profile)["requested"] == len(selected), settings)
        return profile, settings

    def queue_all(profile, count):
        for requested in range(2, count + 2, 2):
            response = run("backfill", "queue", profile)
            require(response == {"status": "queued", "queued_through": min(requested, count)}, response)

    def inspect(profile):
        report = run("backfill", "inspect", profile)
        members = report["members"][:]
        next_index = report["next"]
        while next_index is not None:
            page = run("backfill", "inspect", profile, next_index)
            members.extend(page["members"])
            next_index = page["next"]
        return report["campaign"], report["position"], members

    def settle(profile, index):
        response = run("backfill", "apply", profile, index)
        require(response["status"] == "settled", response)
        return response

    def assert_effects(settings, selected, applied):
        database = Path(settings["workspace"]) / "native.sqlite"
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as conn:
            requests = conn.execute("SELECT request_key FROM trigger_request_intent ORDER BY request_key")
            require([key for key, in requests] == [f"stage-day-v1:{day}" for day in selected], selected)
            require(conn.execute("SELECT count(*) FROM daily_campaign_stage").fetchone() == (len(selected),),
                    selected)
            effects = [day for day, evidence in zip(selected, applied, strict=True) if "confirmation" in evidence]
            require(conn.execute("SELECT count(*) FROM daily_campaign_apply").fetchone() == (len(effects),),
                    selected)
        target = Path(settings["target_path"])
        with closing(sqlite3.connect(target.as_uri() + "?mode=ro", uri=True)) as conn:
            require(conn.execute("SELECT day FROM target_receipt ORDER BY day").fetchall() == [(day,) for day in effects],
                    effects)

    first_membership = membership(days, None, 2)
    first_space = space(first_membership, days, 3)
    original, options = provision("original", days, first_space)
    empty_space = space(first_membership, [], 9)
    empty_workspace = root / "empty-campaign"
    deployment = run("capture", "init", empty_workspace)
    empty_target = root / "empty-target.sqlite"
    identity = run("backfill", "init-target", empty_target)["identity"]
    empty_profile = root / "empty-selection.json"
    private(empty_profile, json.dumps({
        **options, "workspace": str(empty_workspace), "target_path": str(empty_target),
        "destination_identity": identity, "target_scope": {
            **options["target_scope"], "namespace": deployment["namespace"],
        },
        "campaign": {
            **options["campaign"], "registered_source": {
                **options["campaign"]["registered_source"], "space_revision": empty_space,
            },
        },
    }).encode())
    run("backfill", "provision", empty_profile, refused=True)
    empty_db = empty_workspace / "native.sqlite"
    with closing(sqlite3.connect(empty_db.as_uri() + "?mode=ro", uri=True)) as conn:
        require(conn.execute("SELECT count(*) FROM daily_campaign").fetchone() == (0,),
                "empty selection created a campaign")
        require(conn.execute("SELECT count(*) FROM trigger_request_intent").fetchone() == (0,),
                "empty selection created source requests")
    with closing(sqlite3.connect(empty_target.as_uri() + "?mode=ro", uri=True)) as conn:
        require(conn.execute("SELECT scope FROM target_binding").fetchone() == (None,),
                "empty selection bound the destination")
    require(run("backfill", "queue", original)["queued_through"] == 2, "original first page")
    later = run("backfill", "stage", original, 1)
    require(later["status"] == "staged", later)
    require(run("backfill", "apply", original, 1)["status"] == "waiting",
            "a selected successor crossed an unsettled predecessor across a gap")
    stopped = inspect(original)
    require([member["day"] for member in stopped[2]] == days and stopped[1]["settled_through"] == 0, stopped)

    retired = membership(retired_days, first_membership, 4, retired=[20_002])
    refused = space(retired, days, 5, refused=True)
    require("RETIRED_PARTITION_AXIS_VALUE" in refused, refused)
    retired_space = space(retired, retired_days, 6)
    retired_profile, retired_options = provision("retired", retired_days, retired_space)
    require(inspect(original) == stopped, "retirement reinterpreted the admitted original")
    queue_all(retired_profile, len(retired_days))
    retired_receipts = []
    for index in range(len(retired_days)):
        run("backfill", "stage", retired_profile, index)
        retired_receipts.append(settle(retired_profile, index))
    retired_history = inspect(retired_profile)
    require([member["day"] for member in retired_history[2]] == retired_days, retired_history)
    assert_effects(retired_options, retired_days, retired_receipts)

    reintroduced = membership(days, retired, 7)
    reintroduced_space = space(reintroduced, days, 8)
    fresh, fresh_options = provision("reintroduced", days, reintroduced_space)
    require(inspect(original) == stopped and inspect(retired_profile) == retired_history,
            "reintroduction changed admitted history")
    require(inspect(fresh)[0]["registered_selection"]["membership_revision"] == reintroduced, fresh)
    crossed = root / "crossed.json"
    settings = {**options, "campaign": {
        **options["campaign"], "registered_source": {**options["campaign"]["registered_source"],
                                                      "space_revision": reintroduced_space},
    }}
    private(crossed, json.dumps(settings).encode())
    run("backfill", "queue", crossed, refused=True)
    require(inspect(original) == stopped, "a successor profile advanced the old cursor")
    registry.rename(root / "offline-registry")

    queue_all(fresh, len(days))
    fresh_receipts = []
    for index in range(len(days)):
        run("backfill", "stage", fresh, index)
        fresh_receipts.append(settle(fresh, index))
    assert_effects(fresh_options, days, fresh_receipts)

    require(run("backfill", "queue", original)["queued_through"] == len(days), "original resumed queue")
    first = run("backfill", "stage", original, 0)
    repeated = run("backfill", "stage", original, 1)
    require(first["status"] == "staged" and repeated == later, (first, repeated))
    applied = [settle(original, 0), settle(original, 1)]
    require(applied[1]["stage_receipt"] == later["receipt"], applied)
    require(applied[1]["stage_receipt"] != fresh_receipts[1]["stage_receipt"], applied)
    run("backfill", "stage", original, 2)
    applied.append(settle(original, 2))
    require(applied[2]["confirmation"]["changed_rows"] == 0, applied)
    require(run("backfill", "stage", original, 3)["status"] == "completed_empty", "selected empty source")
    applied.append(settle(original, 3))
    require("confirmation" not in applied[3], applied)
    completed = inspect(original)
    require(completed[1]["settled_through"] == len(days) and
            completed[0]["registered_selection"]["membership_revision"] == first_membership, completed)
    assert_effects(options, days, applied)
    # The same supported inactive campaign reader must work without registry, source, target or CAS.
    restore_and_inspect(run, root, options, len(days), applied)
    print("registered SQLite campaign preserves sparse admission across retirement and reintroduction")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="rf-backfill-membership-") as temp:
        root = Path(temp)
        flow, env = install_sqlite_venv(root, args.wheel.resolve(strict=True))
        exercise(root, flow, env)
