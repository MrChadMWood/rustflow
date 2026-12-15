"""Bind a registered Wednesday-start week and resume exact ordinary DATA receipts."""

import argparse
from datetime import datetime, timezone
from hashlib import sha256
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
RETAINED = "resume plan does not match the retained ordinary DAG"
PUBLICATION_SOURCE = SOURCE.replace(
    '@task(inputs={"opening"', '@task(assets=["daily:total", "summary:total"], inputs={"opening"'
).replace(
    "    return early + late + reference\n",
    '''    return {
        "civil-day:1730592000": b"week:Nov3",
        "civil-day:1730764800": b"week:Nov5",
        "whole-asset": b"week:whole",
    }
''',
)


def seconds(year, month, day, hour=0):
    return int(datetime(year, month, day, hour, tzinfo=timezone.utc).timestamp())


def scalar(value):
    return {"tag": "int", "decimal": str(value)}


def publication_checks(root, graph, profile, weekly_v3, scalar_bind, control,
                       call, write, refuse, native, environment, *,
                       region_keys=("membership_revision",), invalid_profiles=(), alternative_profiles=()):
    def bind():
        return json.loads(call("bind-window", profile, graph).stdout)

    def state(target):
        with sqlite3.connect(target.as_uri() + "?mode=ro", uri=True) as conn:
            return tuple(conn.iterdump())

    def sink_rows(target):
        with sqlite3.connect(target.as_uri() + "?mode=ro", uri=True) as conn:
            return conn.execute("""
                SELECT t.id, t.epoch, t.state, r.generation, r.released, a.commit_id, o.commit_id
                FROM attempt t JOIN mapped_window_sink_claim c ON c.attempt = t.id
                JOIN write_reservation r USING (generation)
                LEFT JOIN accepted a ON (a.run, a.revision, a.task, a.epoch)
                    = (t.run, t.revision, t.task, t.epoch)
                LEFT JOIN outcome_outbox o USING (commit_id)
            """).fetchall()

    def pins(bound, *fields):
        return [arg for field in (*fields, "exact_input_pin", "publication_pin") if field in bound
                for arg in ("--" + field.replace("_", "-"), bound[field])]

    def run(verb, target, cas, bound, *args, status=0):
        return call(verb, profile, graph, "--db", target, "--artifact-root", cas,
                    *pins(bound, "window_pin", "plan_revision"), *args, status=status)

    def inspect(target, identity, bound, *, status=0):
        return call("inspect-window", profile, "--db", target, "--incarnation", identity,
                    *pins(bound, "window_pin", "graph_revision"), status=status)

    bound = bind()
    month = weekly_v3["publication_month_start_local_seconds"]
    require(bound["version"] == 3 and bound["publication_month_start_local_seconds"] == month
            and not bound["execution_authorized"] and "accepted_coverage" not in bound, bound)
    window_keys = ("window_pin", "exact_input_pin", "required_inputs", "utc_intervals",
                   "source_space_revision", "mapping_relation_revision", "time_axis_binding_id",
                   "calendar_contract_id", "source_digest", "week_start",
                   "window_start_local", "window_end_local", *region_keys)
    for key in window_keys:
        require(bound[key] == scalar_bind[key], key)
    require(len({bound[key] for key in ("window_pin", "exact_input_pin", "publication_pin", "plan_revision")}) == 4,
            bound)
    if "publication_pin" in control:
        for key in ("publication_pin", "exact_input_pin", "graph_revision"):
            require(bound[key] == control[key], key)
        require(bound["window_pin"] != control["window_pin"]
                and bound["plan_revision"] != control["plan_revision"], control)
    requested = bound["requested_coverage"]
    keys = ["civil-day:1730592000", "civil-day:1730764800", "whole-asset"]
    require([row["slot_key"] for row in requested] == keys, requested)
    for day, old in zip(requested, control["requested_coverage"], strict=True):
        for key in ("slot_key", "asset", "coordinate", "utc_intervals"):
            require(day.get(key) == old.get(key), (key, day, old))
        require(day["slot"]["scope"] == old["slot"]["scope"]
                and day["slot"]["binding"] != old["slot"]["binding"], (day, old))
    first, second, _ = requested
    require(first["utc_intervals"] == [
        {"start_utc": seconds(2024, 11, 3, 4), "end_utc": seconds(2024, 11, 3, 6), "offset_seconds": -14400},
        {"start_utc": seconds(2024, 11, 3, 6), "end_utc": seconds(2024, 11, 4, 5), "offset_seconds": -18000},
    ], first)
    require(second["utc_intervals"] == [
        {"start_utc": seconds(2024, 11, 5, 5), "end_utc": seconds(2024, 11, 6, 5), "offset_seconds": -18000},
    ], second)
    print("independent November publication:", json.dumps(bound, sort_keys=True), flush=True)

    # An October publication is valid even when its first day is outside
    # the input week. Its requested output pins cannot open the November run.
    selection = weekly_v3["selected_two_day_publication"]
    october_profile = weekly_v3 | {
        "publication_month_start_local_seconds": seconds(2024, 10, 1),
        "selected_two_day_publication": selection | {
            "civil": selection["civil"] | {"day_start_local_seconds": seconds(2024, 10, 28)},
            "second_day_start_local_seconds": seconds(2024, 10, 31),
        },
    }
    write(profile, october_profile)
    october = bind()
    require(october["requested_coverage"][0]["day_start_local_seconds"] < bound["window_start_local"], october)
    for key in ("window_pin", "exact_input_pin", "graph_revision"):
        require(october[key] == bound[key], key)
    for key in ("publication_pin", "plan_revision"):
        require(october[key] != bound[key], key)
    print("independent October alternative:", json.dumps(october, sort_keys=True), flush=True)

    target, cas = root / "original.sqlite", root / "cas"
    cas.mkdir(mode=0o700)
    absent = root / "must-not-create.sqlite"
    alternatives = []
    for label, alternative in alternative_profiles:
        write(profile, alternative)
        fresh = bind()
        for key in ("required_inputs", "exact_input_pin", "publication_pin", "graph_revision"):
            require(fresh[key] == bound[key], (label, key))
        for key in ("window_pin", "plan_revision"):
            require(fresh[key] != bound[key], (label, key))
        for a, b in zip(fresh["requested_coverage"], requested, strict=True):
            require(a["slot"]["scope"] == b["slot"]["scope"]
                    and a["slot"]["binding"] != b["slot"]["binding"], (label, a, b))
        print(f"alternative {label} pins:", json.dumps(fresh, sort_keys=True), flush=True)
        refuse(f"crossed {label} pins", run("run-window", absent, cas, bound, status=None), BINDING)
        alternatives.append((label, alternative, fresh))
    for label, invalid in (
        *invalid_profiles,
        ("wrong month for both days", weekly_v3 | {"publication_month_start_local_seconds": seconds(2024, 10, 1)}),
        ("non-month-start bound", weekly_v3 | {"publication_month_start_local_seconds": seconds(2024, 11, 2)}),
        ("day in the input week but outside publication month", weekly_v3 | {
            "selected_two_day_publication": selection | {
                "civil": selection["civil"] | {"day_start_local_seconds": seconds(2024, 10, 31)},
            },
        }),
        ("in-month day outside the proven calendar horizon", weekly_v3 | {
            "horizon_end_utc": seconds(2024, 11, 10),
            "selected_two_day_publication": selection | {"second_day_start_local_seconds": seconds(2024, 11, 30)},
        }),
        ("inline weekly publication", weekly_v3 | {"registered_source": None}),
    ):
        write(profile, invalid)
        refuse(f"bind: {label}", call("bind-window", profile, graph, status=None), BINDING)
        refuse(label, run("run-window", absent, cas, bound, status=None), BINDING)
    write(profile, weekly_v3)
    invalid_pins = (
        ("missing publication pin", {k: v for k, v in bound.items() if k != "publication_pin"}),
        ("missing exact input pin", {k: v for k, v in bound.items() if k != "exact_input_pin"}),
        ("swapped exact input and publication pins", bound | {
            "exact_input_pin": bound["publication_pin"], "publication_pin": bound["exact_input_pin"],
        }),
        ("crossed publication pin", bound | {"publication_pin": october["publication_pin"]}),
    )
    for label, invalid in invalid_pins:
        refuse(label, run("run-window", absent, cas, invalid, status=None), BINDING)
    calls = root / "consumer-calls"
    require(not absent.exists() and not list(cas.iterdir()) and not calls.exists(), root)

    def prime(target, cas):
        steps = [run("run-window", target, cas, bound, "--max-attempts", 1, status=1)]
        with sqlite3.connect(target.as_uri() + "?mode=ro", uri=True) as conn:
            identity, = conn.execute("SELECT incarnation FROM deployment").fetchone()
        for _ in range(len(bound["required_inputs"]) - 1):
            steps.append(run("resume-window", target, cas, bound, "--incarnation", identity,
                             "--max-attempts", 1, status=1))
        require(all(step.stdout and not step.stderr for step in steps),
                [(step.stdout, step.stderr) for step in steps])
        stopped = json.loads(inspect(target, identity, bound).stdout)
        require(stopped["requested_coverage"] == requested and stopped["accepted_coverage"] == []
                and all(stopped["output_evidence"].values()) and sink_rows(target) == [], stopped)
        for key in window_keys:
            require(stopped[key] == bound[key], key)
        with sqlite3.connect(target.as_uri() + "?mode=ro", uri=True) as conn:
            commits = dict(conn.execute("SELECT task, commit_id FROM accepted WHERE succeeded"))
        require(commits == {row["producer"]: stopped["output_evidence"][row["input"]]["commit"]
                            for row in bound["required_inputs"]}, stopped)
        return identity, stopped

    identity, stopped = prime(target, cas)
    print("original producer receipts before publication:", json.dumps(stopped["output_evidence"], sort_keys=True),
          flush=True)
    # The bounded native dispatcher must not truncate an overlong request
    # into a valid inspection with the exact preceding pins.
    extra_arg = subprocess.run(
        [native, "mapped", "inspect-window", profile, target,
         bound["window_pin"], bound["graph_revision"], identity, bound["exact_input_pin"],
         "--publication-pin", bound["publication_pin"], "unexpected"],
        cwd=root, env=environment, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20, check=False,
    )
    require(extra_arg.returncode != 0, extra_arg)
    refuse("extra operand on exact native inspection", extra_arg, BINDING)
    saved = state(target)
    for label, alternative, fresh in alternatives:
        write(profile, alternative)
        refuse(f"valid alternative {label} cannot resume original week",
               run("resume-window", target, cas, fresh, "--incarnation", identity, status=None), RETAINED)
        refuse(f"valid alternative {label} cannot inspect original week",
               inspect(target, identity, fresh, status=None), BINDING)
    write(profile, weekly_v3)
    require(state(target) == saved and not calls.exists()
            and json.loads(inspect(target, identity, bound).stdout) == stopped, stopped)

    done = run("resume-window", target, cas, bound, "--incarnation", identity)
    after = json.loads(inspect(target, identity, bound).stdout)
    actual = after["accepted_coverage"]
    require(after["requested_coverage"] == requested and after["output_evidence"] == stopped["output_evidence"]
            and after["publication_pin"] == bound["publication_pin"] and len(actual) == 3, after)
    for key in window_keys:
        require(after[key] == bound[key], key)
    receipt = actual[0]["receipt"]
    completion = receipt["completion"]
    require(completion["fence"]["invocation"] == first["invocation"]
            and completion["fence"]["deployment"]["incarnation"] == identity, receipt)
    attempt, commit = completion["fence"]["attempt"], completion["commit"]
    require(sink_rows(target) == [(attempt, 1, "accepted", 1, 1, commit, commit)], receipt)
    namespace = completion["fence"]["deployment"]["namespace"]

    def blob_at(cas, data):
        return cas / namespace / f"blob-{sha256(data).hexdigest()}"

    for got, wanted, data in zip(actual, requested, (b"week:Nov3", b"week:Nov5", b"week:whole"), strict=True):
        require(got["slot_key"] == wanted["slot_key"] and got["coordinate"] == wanted["slot"]["coordinate"]
                and got["binding"] == wanted["slot"]["binding"] and got["receipt"] == receipt, got)
        require(got["artifact"]["blob_digest"] == f"sha256:{sha256(data).hexdigest()}"
                and blob_at(cas, data).read_bytes() == data, got)
    require(len({row["materialization_id"] for row in actual}) == 3, actual)
    saved = state(target), calls.read_bytes()
    require(saved[1] == b"once\n", saved[1])
    cas.rename(root / "offline-cas")
    for label, invalid in invalid_pins:
        refuse(f"settled resume: {label}",
               run("resume-window", target, cas, invalid, "--incarnation", identity, status=None), BINDING)
        refuse(f"settled inspect: {label}", inspect(target, identity, invalid, status=None), BINDING)
    write(profile, october_profile)
    refuse("valid October request cannot replay November",
           run("resume-window", target, cas, october, "--incarnation", identity, status=None), RETAINED)
    refuse("valid October request cannot read November",
           inspect(target, identity, october, status=None), BINDING)
    write(profile, weekly_v3)
    require(run("resume-window", target, cas, bound, "--incarnation", identity).stdout == done.stdout, done)
    offline = graph.with_name("offline.py")
    graph.rename(offline)
    require(json.loads(inspect(target, identity, bound).stdout) == after, after)
    registry = Path(weekly_v3["registered_source"]["registry"])
    offline_registry = registry.rename(root / "offline-registry")
    refuse("settled inspect still requires exact registry", inspect(target, identity, bound, status=None),
           "STORAGE_IO")
    offline_registry.rename(registry)
    require((state(target), calls.read_bytes()) == saved and not cas.exists(), target)
    offline.rename(graph)
    print("offline November receipt:", json.dumps(after, sort_keys=True), flush=True)

    partial, cas = root / "partial.sqlite", root / "partial-cas"
    cas.mkdir(mode=0o700)
    identity, stopped = prime(partial, cas)
    first_blob, obstructed, whole = [blob_at(cas, data) for data in (b"week:Nov3", b"week:Nov5", b"week:whole")]
    obstructed.parent.mkdir(mode=0o700, exist_ok=True)
    obstructed.mkdir()
    refuse("partial staging", run("resume-window", partial, cas, bound, "--incarnation", identity, status=None),
           "materialization output staging failed")
    require(first_blob.read_bytes() == b"week:Nov3" and not whole.exists(), cas)
    obstructed.rmdir()
    rows = sink_rows(partial)
    require(len(rows) == 1 and rows[0][1:] == (1, "dispatch", 1, 0, None, None), rows)
    with sqlite3.connect(partial) as conn:
        require(conn.execute("SELECT scope_count FROM invocation WHERE task='total'").fetchone() == (3,), rows)
        # Exercise the existing expiry transition on the original fence,
        # without a timing sleep or modifying the reservation/authority.
        conn.execute("UPDATE attempt SET deadline = 0 WHERE id = ?", (rows[0][0],))
    run("resume-window", partial, cas, bound, "--incarnation", identity, status=1)
    require(sink_rows(partial) == [(rows[0][0], 1, "held", 1, 0, None, None)], sink_rows(partial))
    held = state(partial)
    run("resume-window", partial, cas, bound, "--incarnation", identity, status=1)
    require(state(partial) == held, "repeated resume changed the original staging hold")
    require(json.loads(inspect(partial, identity, bound).stdout) == stopped, stopped)
    require(calls.read_bytes() == b"once\nonce\n" and not obstructed.exists() and not whole.exists(), cas)
    print(f"partial staging retained original three-scope hold: {rows[0][0]}", flush=True)
    print("registered weekly DATA and independent month on stock SQLite v3 passed", flush=True)


def exercise(root, flow, environment, *, baseline=False, publication=None):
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

    if publication:
        graph.write_text(PUBLICATION_SOURCE, encoding="utf-8")
        selection = {
            "civil": {"asset": "daily:total", "day_start_local_seconds": seconds(2024, 11, 3)},
            "second_day_start_local_seconds": seconds(2024, 11, 5),
            "unpartitioned_asset": "summary:total",
        }
        weekly_v3 = original | {"version": 3, "selected_two_day_publication": selection}
        # Show the same stock v3 sink and day slots are valid with a month
        # anchor, before isolating refusal of the verified weekly selection.
        monthly_v3 = {
            key: value for key, value in weekly_v3.items() if key not in ("week_start", "registered_source")
        } | {
            "preceding_months": 1, "anchor_local_seconds": seconds(2024, 11, 1),
            "horizon_start_utc": seconds(2024, 9, 30), "horizon_end_utc": seconds(2024, 12, 2),
            "members": members[1:-1],
        }
        write(profile, monthly_v3)
        monthly = json.loads(call("bind-window", profile, graph).stdout)
        write(profile, weekly_v3)
        refuse("weekly v3 without a publication month",
               call("bind-window", profile, graph, status=None), BINDING)
        weekly_v3["publication_month_start_local_seconds"] = seconds(2024, 11, 1)
        write(profile, weekly_v3)
        if publication == "baseline":
            refuse("baseline has no separate publication month",
                   call("bind-window", profile, graph, status=None), "INVALID_RECOVERY_CONFIG")
            require(not db.exists() and not absent.exists() and not (root / "consumer-calls").exists(), root)
            print("baseline bound the exact registered week and monthly v3 separately; weekly v3 refused", flush=True)
            return
        native = subprocess.check_output(
            [flow.with_name("python"), "-I", "-c", "from flow_sdk.local import _NATIVE; print(_NATIVE)"],
            cwd=root, env=environment, text=True,
        ).strip()
        more = [*original["members"], {
            "utc_seconds": seconds(2024, 11, 7, 5), "input": "later", "producer": "later_root",
        }]
        _, fresh_space = register_space(4, more, previous=bound["membership_revision"])
        fresh = weekly_v3 | {
            "members": more, "registered_source": original["registered_source"] | {"space_revision": fresh_space},
        }
        publication_checks(root, graph, profile, weekly_v3, bound, monthly,
                           call, write, refuse, native, environment,
                           alternative_profiles=(("registered membership", fresh),))
        return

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
           RETAINED)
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
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--baseline", action="store_true")
    mode.add_argument("--publication", choices=("baseline", "candidate"))
    args = parser.parse_args()
    with TemporaryDirectory(prefix="rf-ordinary-week-") as temp:
        root = Path(temp)
        flow, env = install_sqlite_venv(root, args.wheel.resolve(strict=True))
        exercise(root, flow, env, baseline=args.baseline, publication=args.publication)
