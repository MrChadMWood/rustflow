"""R32-D: one installed task reads many hourly partitions and an unpartitioned
input and publishes several daily partitions and a second asset (SQLite).

The stock `flow mapped` route binds a registered, sparse time x region space
on a DYNAMIC hourly axis inside a Wednesday-start New York week (including the
2024 fall-back fold) to one ordinary consumer. The consumer also reads one
unpartitioned DATA input and returns five civil days of `daily:total` (Nov 3
is the 25-hour day) and the whole `summary:total` asset in one bundle, bounded
by an independent November publication month. Requested coverage is read back
before execution, after an interrupted publication and after acceptance; only
the accepted bundle produces actual coverage.
"""

import argparse
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import subprocess
from tempfile import TemporaryDirectory

from local_preview import ROOT, require
from ordinary_retry import install_sqlite_venv
from ordinary_weekly_window import BINDING, RETAINED, scalar, seconds

NEW_YORK = ROOT / "tests/fixtures/calendar/monthly/America_New_York.tzif"
CHOSEN, OTHER = "raw-harbor", "raw-upland"
CIVIL, WHOLE = "daily:total", "summary:total"
# Local midnights (local wall-clock epoch seconds) of the selected output days.
DAYS = [seconds(2024, 11, day) for day in (2, 3, 4, 5, 29)]
MONTH = seconds(2024, 11, 1)
WEEK_START, WEEK_END = seconds(2024, 10, 30, 4), seconds(2024, 11, 6, 5)  # 169 UTC hours
FOLD = seconds(2024, 11, 3, 6)  # EDT -> EST


def local_day(utc):
    """New York local midnight for a UTC instant in this fixed 2024 span."""
    offset = -4 if utc < FOLD else -5
    local = datetime.fromtimestamp(utc, timezone.utc) + timedelta(hours=offset)
    return seconds(local.year, local.month, local.day)


def text(value):
    return {"tag": "text", "value": value}


def member(utc, region):
    name = region.split("-")[1]
    return {"utc_seconds": utc, "region": region, "input": f"{name}_{utc}", "producer": f"p_{name}_{utc}"}


def native_order(rows):
    """Profile rows list the registered sparse tuples in native space order."""
    return sorted(rows, key=lambda r: (r["region"], r["utc_seconds"]))


def chosen_hours():
    """Every hour of the 25-hour Nov 3 day, plus sparse hours elsewhere in the week."""
    nov3 = [seconds(2024, 11, 3, 4) + 3600 * n for n in range(25)]
    return [WEEK_START, seconds(2024, 11, 1, 16), seconds(2024, 11, 2, 12), *nov3,
            seconds(2024, 11, 4, 5), seconds(2024, 11, 5, 15), WEEK_END - 3600]


def graph_source(selected, side):
    """One scalar root per selected hourly tuple, one whole root, and the consumer."""
    lines = ["from pathlib import Path", "from flow_sdk.local import task", ""]
    for row in selected:
        lines += ["@task", f"def {row['producer']}():", f"    return {row['utc_seconds'] % 100003}", ""]
    lines += ["@task", f"def {side['producer']}():", "    return 23", ""]
    names = [row["input"] for row in selected] + [side["input"]]
    inputs = {row["input"]: row["producer"] for row in selected} | {side["input"]: side["producer"]}
    day_of = {row["input"]: local_day(row["utc_seconds"]) for row in selected}
    lines += [
        f"@task(assets=[{CIVIL!r}, {WHOLE!r}], inputs={inputs!r})",
        f"def total({', '.join(names)}):",
        "    values = dict(locals())",
        f"    DAY_OF = {day_of!r}",
        f"    DAYS = {DAYS!r}",
        f"    reference = values.pop({side['input']!r})",
        "    assert reference == 23",
        "    with Path('consumer-calls').open('a', encoding='utf-8') as log:",
        "        log.write('once\\n')",
        "    out = {}",
        "    for day in DAYS:",
        "        hours = [v for k, v in values.items() if DAY_OF[k] == day]",
        "        out[f'civil-day:{day}'] = f'{day}:hours={len(hours)}:sum={sum(hours)}'.encode()",
        "    out['whole-asset'] = f'hours={len(values)}:reference={reference}'.encode()",
        "    return out",
    ]
    return "\n".join(lines) + "\n"


def expected_bytes(selected):
    out = {}
    for day in DAYS:
        hours = [row["utc_seconds"] % 100003 for row in selected if local_day(row["utc_seconds"]) == day]
        out[f"civil-day:{day}"] = f"{day}:hours={len(hours)}:sum={sum(hours)}".encode()
    out["whole-asset"] = f"hours={len(selected)}:reference=23".encode()
    return out


class Journey:
    def __init__(self, root, flow, env):
        self.root, self.flow, self.env = root, flow, env
        self.graph, self.profile = root / "graph.py", root / "window.json"
        self.registry, self.declaration = root / "partitions", root / "record.json"
        self.calls = root / "consumer-calls"
        self.sequence = 0

    def write(self, path, value):
        path.write_text(json.dumps(value), encoding="utf-8")
        path.chmod(0o600)

    def call(self, *args, status=0):
        result = subprocess.run(
            [self.flow, "mapped", *map(str, args)], cwd=self.root, env=self.env,
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60, check=False,
        )
        require(result.returncode == status if status is not None else result.returncode != 0,
                (args, result.returncode, result.stdout, result.stderr))
        return result

    def refuse(self, label, result, diagnostic=BINDING):
        require(not result.stdout and diagnostic in result.stderr, (label, result))
        print(f"refused {label}: {result.stderr.strip()}", flush=True)

    def intent(self):
        self.sequence += 1
        return f"command:r128:{self.sequence:032x}"

    def register(self, kind, payload):
        self.write(self.declaration, {"kind": kind, "payload": payload})
        return json.loads(self.call("register-partition", self.registry, self.declaration,
                                    self.intent()).stdout)["record_id"]

    def membership(self, values, previous=None, retired=()):
        return self.register("partition_membership", {
            "axis": "utc_seconds", "value_type": "INT", "previous_revision_id": previous,
            "active_values": [scalar(v) for v in sorted(values)],
            "retired_values": [scalar(v) for v in sorted(retired)],
        })

    def space(self, membership, rows):
        return self.register("partition_space", {
            "axes": ["region", "utc_seconds"],
            "members": [{"region": text(r["region"]), "utc_seconds": scalar(r["utc_seconds"])}
                        for r in sorted(rows, key=lambda r: (r["region"], str(r["utc_seconds"])))],
            "axis_definitions": {"utc_seconds": {"kind": "DYNAMIC", "membership_revision_id": membership}},
        })

    def rename(self, source, target):
        def region_space(region):
            return self.register("partition_space", {"axes": ["region"], "members": [{"region": text(region)}]})

        return self.register("partition_mapping", {
            "source_space_revision_id": region_space(source),
            "target_space_revision_id": region_space(target), "pairs": [[0, 0]],
        })

    def bind(self):
        return json.loads(self.call("bind-window", self.profile, self.graph).stdout)

    @staticmethod
    def pins(bound, *fields):
        return [arg for field in (*fields, "exact_input_pin", "publication_pin") if field in bound
                for arg in ("--" + field.replace("_", "-"), bound[field])]

    def run(self, verb, db, cas, bound, *args, status=0):
        return self.call(verb, self.profile, self.graph, "--db", db, "--artifact-root", cas,
                         *self.pins(bound, "window_pin", "plan_revision"), *args, status=status)

    def inspect(self, db, identity, bound, *, status=0):
        return self.call("inspect-window", self.profile, "--db", db, "--incarnation", identity,
                         *self.pins(bound, "window_pin", "graph_revision"), status=status)


def state(db):
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
        return tuple(conn.iterdump())


def exercise(root, flow, env):
    j = Journey(root, flow, env)
    hours = chosen_hours()
    selected = [member(utc, CHOSEN) for utc in hours]
    # Sparse second region: only some hours, including both fold instants,
    # so a dense region x hour product would invent tuples.
    other = [member(utc, OTHER) for utc in (WEEK_START, FOLD - 3600, FOLD, seconds(2024, 11, 5, 15))]
    outside = [member(WEEK_START - 3600, CHOSEN), member(WEEK_END, CHOSEN)]  # before / exclusive end
    rows = native_order([*outside, *selected, *other])
    active = {r["utc_seconds"] for r in rows} | {seconds(2024, 11, 4, 12)}  # active, no tuple
    side = {"kind": "unpartitioned", "input": "reference", "producer": "z_reference"}

    workspace = json.loads(j.call("init-partitions", j.registry, j.intent()).stdout)["workspace_id"]
    membership = j.membership(active)
    space = j.space(membership, rows)
    mapping = j.rename(CHOSEN, "service-coast")
    registered = {"registry": str(j.registry), "workspace_id": workspace, "space_revision": space}
    selection = {
        "civil": {"asset": CIVIL, "day_start_local_seconds": DAYS[0]},
        "second_day_start_local_seconds": DAYS[1],
        "further_day_start_local_seconds": DAYS[2:],
        "unpartitioned_asset": WHOLE,
    }
    profile = {
        "version": 3, "consumer": "total", "tzif_hex": NEW_YORK.read_bytes().hex(),
        "horizon_start_utc": seconds(2024, 10, 1), "horizon_end_utc": seconds(2024, 12, 2),
        "anchor_local_seconds": seconds(2024, 10, 30), "week_start": "wednesday",
        "members": rows, "exact_input": side, "registered_source": registered,
        "registered_region_mapping": mapping, "selected_two_day_publication": selection,
        "publication_month_start_local_seconds": MONTH,
    }
    source = graph_source(selected, side)
    j.graph.write_text(source, encoding="utf-8")
    j.write(j.profile, profile)

    # 1. Plan: exact inputs and requested coverage, without execution authority.
    bound = j.bind()
    require(bound["version"] == 3 and not bound["execution_authorized"]
            and "accepted_coverage" not in bound, bound)
    require(bound["week_start"] == "wednesday" and bound["membership_revisions"] == {"utc_seconds": membership}
            and bound["source_space_revision"] == space and bound["registered_region_mapping"] == mapping
            and bound["source_region"] == CHOSEN and bound["target_region"] == "service-coast", bound)
    require(bound["utc_intervals"] == [
        {"start_utc": WEEK_START, "end_utc": FOLD, "offset_seconds": -14400},
        {"start_utc": FOLD, "end_utc": WEEK_END, "offset_seconds": -18000},
    ] and WEEK_END - WEEK_START == 169 * 3600, bound)
    required = bound["required_inputs"]
    require(required[-1] == side, required)
    hourly = [{k: v for k, v in row.items() if k != "source_member"} for row in required[:-1]]
    require(sorted(hourly, key=lambda r: r["utc_seconds"]) == selected, hourly)
    require(len({row["source_member"] for row in required[:-1]}) == len(selected), required)
    # The repeated 01:00 civil hour is two distinct hourly inputs.
    require({FOLD - 3600, FOLD} <= {row["utc_seconds"] for row in hourly}, hourly)
    print(f"bound {len(hourly)} hourly tuples of {CHOSEN} plus one unpartitioned input", flush=True)

    requested = bound["requested_coverage"]
    keys = [f"civil-day:{day}" for day in DAYS] + ["whole-asset"]
    require([row["slot_key"] for row in requested] == keys
            and [row["asset"] for row in requested] == [CIVIL] * len(DAYS) + [WHOLE], requested)
    spans = [(row["utc_intervals"][-1]["end_utc"] - row["utc_intervals"][0]["start_utc"]) // 3600
             for row in requested[:-1]]
    require(spans == [24, 25, 24, 24, 24], spans)
    require(requested[1]["utc_intervals"] == [
        {"start_utc": seconds(2024, 11, 3, 4), "end_utc": FOLD, "offset_seconds": -14400},
        {"start_utc": FOLD, "end_utc": seconds(2024, 11, 4, 5), "offset_seconds": -18000},
    ], requested[1])
    require(len({row["slot"]["scope"]["asset"] for row in requested[:-1]}) == 1
            and len({row["slot"]["coordinate"] for row in requested}) == len(keys)
            and len({row["slot"]["binding"] for row in requested}) == len(keys)
            and [row["slot"]["scope"].get("partition") for row in requested] == keys[:-1] + [None], requested)
    print("requested coverage:", json.dumps([{k: r[k] for k in ("slot_key", "asset", "utc_intervals")
                                               if k in r} for r in requested]), flush=True)

    # 2. A monthly input definition binds the same output days and slices.
    monthly = {k: v for k, v in profile.items() if k not in (
        "week_start", "registered_source", "registered_region_mapping", "publication_month_start_local_seconds",
    )} | {
        "preceding_months": 1, "anchor_local_seconds": MONTH,
        "horizon_start_utc": seconds(2024, 9, 30), "horizon_end_utc": seconds(2024, 12, 2),
        "members": [{k: v for k, v in r.items() if k != "region"} for r in selected],
    }
    j.write(j.profile, monthly)
    month_bound = j.bind()
    require(month_bound["window_start_local"] == seconds(2024, 10, 1)
            and month_bound["window_end_local"] == seconds(2024, 12, 1)
            and "publication_pin" not in month_bound, month_bound)
    for mine, theirs in zip(requested, month_bound["requested_coverage"], strict=True):
        require(mine["slot"]["coordinate"] == theirs["slot"]["coordinate"]
                and mine["slot"]["scope"] == theirs["slot"]["scope"]
                and mine["slot"]["binding"] != theirs["slot"]["binding"], (mine, theirs))
    print("monthly input window binds the same five day coordinates and slices", flush=True)

    # 3. Refusals before any target is created.
    absent, cas = root / "must-not-create.sqlite", root / "cas"
    cas.mkdir(mode=0o700)
    invented = member(seconds(2024, 11, 4, 12), CHOSEN)  # active hour without a registered tuple
    for label, changed in (
        ("day out of date order", selection | {"further_day_start_local_seconds": [DAYS[4], DAYS[2]]}),
        ("repeated day", selection | {"further_day_start_local_seconds": [DAYS[1], DAYS[3]]}),
        ("day outside the publication month", selection | {
            "further_day_start_local_seconds": [DAYS[2], seconds(2024, 12, 1)]}),
        ("non-midnight day", selection | {"further_day_start_local_seconds": [DAYS[2] + 3600]}),
    ):
        j.write(j.profile, profile | {"selected_two_day_publication": changed})
        j.refuse(f"bind: {label}", j.call("bind-window", j.profile, j.graph, status=None))
        j.refuse(label, j.run("run-window", absent, cas, bound, status=None))
    for label, changed in (
        ("missing unpartitioned input", profile | {"exact_input": None}),
        ("invented sparse tuple", profile | {"members": native_order([*rows, invented])}),
        ("missing registered tuple", profile | {"members": [r for r in rows if r != selected[5]]}),
        ("missing publication month", {k: v for k, v in profile.items()
                                       if k != "publication_month_start_local_seconds"}),
    ):
        j.write(j.profile, changed)
        j.refuse(label, j.run("run-window", absent, cas, bound, status=None))
    j.write(j.profile, profile)
    # Same fold hour, other region: selected[5] and other[2] are both at FOLD.
    swapped = [*selected[:5], selected[5] | {"producer": other[2]["producer"]}, *selected[6:]]
    j.graph.write_text(graph_source(swapped, side), encoding="utf-8")
    j.refuse("other-region hour substituted as DATA", j.call("bind-window", j.profile, j.graph, status=None))
    j.graph.write_text(source, encoding="utf-8")
    for label, pins in (
        ("missing publication pin", {k: v for k, v in bound.items() if k != "publication_pin"}),
        ("missing exact input pin", {k: v for k, v in bound.items() if k != "exact_input_pin"}),
    ):
        j.refuse(label, j.run("run-window", absent, cas, pins, status=None))
    require(not absent.exists() and not list(cas.iterdir()) and not j.calls.exists(), root)

    # 4. Run every input producer, stop before the consumer.
    def prime(db, store):
        steps = [j.run("run-window", db, store, bound, "--max-attempts", 1, status=1)]
        with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
            identity, = conn.execute("SELECT incarnation FROM deployment").fetchone()
        for _ in range(len(required) - 1):
            steps.append(j.run("resume-window", db, store, bound, "--incarnation", identity,
                               "--max-attempts", 1, status=1))
        stopped = json.loads(j.inspect(db, identity, bound).stdout)
        require(stopped["requested_coverage"] == requested and stopped["accepted_coverage"] == []
                and len(stopped["output_evidence"]) == len(required)
                and all(stopped["output_evidence"].values()), stopped)
        return identity, stopped

    db = root / "original.sqlite"
    identity, stopped = prime(db, cas)
    print(f"stopped: {len(requested)} requested slots, accepted_coverage=[] with "
          f"{len(stopped['output_evidence'])} accepted input receipts", flush=True)

    # 5. Dynamic membership changes after the plan was sealed.
    added_hour = seconds(2024, 11, 5, 18)
    retired_hour = selected[3]["utc_seconds"]  # Nov 3 00:00 EDT; no other-region tuple
    grown = j.membership(active | {added_hour}, membership)
    shrunk = j.membership((active | {added_hour}) - {retired_hour}, grown, retired=[retired_hour])
    fresh_selected = [r for r in selected if r["utc_seconds"] != retired_hour] + [member(added_hour, CHOSEN)]
    fresh_rows = native_order([*outside, *fresh_selected, *other])
    fresh_space = j.space(shrunk, fresh_rows)
    fresh_profile = profile | {"members": fresh_rows,
                               "registered_source": registered | {"space_revision": fresh_space}}
    fresh_source = graph_source(sorted(fresh_selected, key=lambda r: r["utc_seconds"]), side)
    j.write(j.profile, fresh_profile)
    j.refuse("original graph against the new membership", j.call("bind-window", j.profile, j.graph, status=None))
    j.graph.write_text(fresh_source, encoding="utf-8")
    fresh = j.bind()
    require(fresh["membership_revisions"] == {"utc_seconds": shrunk} and fresh["source_space_revision"] == fresh_space,
            fresh)
    fresh_hours = {r["utc_seconds"] for r in fresh["required_inputs"][:-1]}
    require(added_hour in fresh_hours and retired_hour not in fresh_hours, fresh_hours)
    for key in ("window_pin", "plan_revision"):
        require(fresh[key] != bound[key], key)
    for new, old in zip(fresh["requested_coverage"], requested, strict=True):
        require(new["slot"]["scope"] == old["slot"]["scope"]
                and new["slot"]["binding"] != old["slot"]["binding"], (new, old))
    saved = state(db)
    j.refuse("new membership cannot resume the original run",
             j.run("resume-window", db, cas, fresh, "--incarnation", identity, status=None), RETAINED)
    j.refuse("new membership cannot read the original run", j.inspect(db, identity, fresh, status=None))
    require(state(db) == saved and not j.calls.exists(), "fresh selection changed the original")
    print(f"membership {membership} -> {shrunk}: retired {retired_hour}, added {added_hour}; "
          "fresh selection has new pins, original run unchanged", flush=True)
    j.write(j.profile, profile)
    j.graph.write_text(source, encoding="utf-8")
    require(json.loads(j.inspect(db, identity, bound).stdout) == stopped, stopped)

    # 6. Resume the original: one consumer call publishes every slot together.
    done = j.run("resume-window", db, cas, bound, "--incarnation", identity)
    after = json.loads(j.inspect(db, identity, bound).stdout)
    actual = after["accepted_coverage"]
    require(after["requested_coverage"] == requested and after["output_evidence"] == stopped["output_evidence"]
            and [row["slot_key"] for row in actual] == keys, after)
    receipt = actual[0]["receipt"]
    require(all(row["receipt"] == receipt for row in actual)
            and len({row["materialization_id"] for row in actual}) == len(keys), actual)
    namespace = receipt["completion"]["fence"]["deployment"]["namespace"]
    wanted = expected_bytes(selected)
    for got, request in zip(actual, requested, strict=True):
        data = wanted[got["slot_key"]]
        require(got["asset"] == request["asset"] and got["coordinate"] == request["slot"]["coordinate"]
                and got["binding"] == request["slot"]["binding"]
                and got["artifact"]["blob_digest"] == f"sha256:{sha256(data).hexdigest()}"
                and (cas / namespace / f"blob-{sha256(data).hexdigest()}").read_bytes() == data, got)
    require(wanted[f"civil-day:{DAYS[1]}"].split(b":")[1] == b"hours=25"
            and wanted[f"civil-day:{DAYS[4]}"].split(b":")[1] == b"hours=0", wanted)
    require(j.calls.read_text(encoding="utf-8") == "once\n", "consumer did not run exactly once")
    print("accepted coverage:", json.dumps([{"slot_key": r["slot_key"], "asset": r["asset"],
                                             "bytes": wanted[r["slot_key"]].decode()} for r in actual]), flush=True)

    # 7. Exact replay and passive reads with source and CAS offline.
    settled = state(db)
    cas.rename(root / "offline-cas")
    j.graph.rename(root / "offline.py")
    require(json.loads(j.inspect(db, identity, bound).stdout) == after, after)
    (root / "offline.py").rename(j.graph)
    require(j.run("resume-window", db, cas, bound, "--incarnation", identity).stdout == done.stdout, done)
    require(state(db) == settled and j.calls.read_text(encoding="utf-8") == "once\n", "replay changed history")
    print("offline replay returned the original receipt", flush=True)

    # 8. Interrupted publication: requested coverage, never partial actual coverage.
    partial, store = root / "partial.sqlite", root / "partial-cas"
    store.mkdir(mode=0o700)
    identity, stopped = prime(partial, store)
    blobs = [store / namespace / f"blob-{sha256(wanted[key]).hexdigest()}" for key in keys]
    blobs[2].parent.mkdir(mode=0o700, exist_ok=True)
    blobs[2].mkdir()
    j.refuse("partial staging", j.run("resume-window", partial, store, bound, "--incarnation", identity,
                                      status=None), "materialization output staging failed")
    blobs[2].rmdir()
    held = json.loads(j.inspect(partial, identity, bound).stdout)
    require(held == stopped and held["accepted_coverage"] == [], held)
    with sqlite3.connect(partial) as conn:
        require(conn.execute("SELECT scope_count FROM invocation WHERE task='total'").fetchone() == (len(keys),),
                "scope count")
        attempt, = conn.execute("SELECT id FROM attempt WHERE task='total'").fetchone()
        conn.execute("UPDATE attempt SET deadline = 0 WHERE id = ?", (attempt,))
    j.run("resume-window", partial, store, bound, "--incarnation", identity, status=1)
    snapshot = state(partial)
    j.run("resume-window", partial, store, bound, "--incarnation", identity, status=1)
    require(state(partial) == snapshot and json.loads(j.inspect(partial, identity, bound).stdout) == stopped,
            "hold changed")
    require(j.calls.read_text(encoding="utf-8") == "once\nonce\n", "held consumer repeated")
    print(f"interrupted staging: {len(keys)} requested, 0 accepted; original attempt {attempt} held", flush=True)
    print("R32-D mixed assets and partitions journey passed on stock SQLite", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="rf-project-d-") as temp:
        root = Path(temp)
        flow, environment = install_sqlite_venv(root, args.wheel.resolve(strict=True))
        exercise(root, flow, environment)
