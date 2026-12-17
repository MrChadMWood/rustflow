"""Exercise the normal installed UTC campaign and exact destination recovery."""

import argparse
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import tempfile
from time import monotonic, sleep, time_ns

from local_preview import require
from ordinary_retry import install_sqlite_venv


def digest(data):
    return "sha256:" + sha256(data).hexdigest()


def private(path, data):
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(data)


def write_source(path, days, daily_rows, *, pad_first=0):
    path.mkdir(mode=0o700)
    leaves = []
    for index, (day, rows) in enumerate(zip(days, daily_rows, strict=True)):
        data = rows if isinstance(rows, bytes) else json.dumps(
            [{"key": key, "value": value} for key, value in rows],
            separators=(",", ":"),
        ).encode()
        if index == 0:
            data += b" " * pad_first
        private(path / f"{index}.json", data)
        leaves.append(digest(f"rustflow/utc-snapshot-leaf/v1\0{day}\0{digest(data)}".encode()))
    width = 1 << (len(leaves) - 1).bit_length()
    levels = [leaves + [digest(b"unused")] * (width - len(leaves))]
    while len(levels[-1]) > 1:
        nodes = levels[-1]
        levels.append([
            digest(f"rustflow/utc-snapshot-node/v1\0{left}\0{right}".encode())
            for left, right in zip(nodes[::2], nodes[1::2], strict=True)
        ])
    for index in range(len(leaves)):
        siblings = [nodes[(index >> depth) ^ 1] for depth, nodes in enumerate(levels[:-1])]
        private(path / f"{index}.proof.json", json.dumps({"siblings": siblings}).encode())
    return levels[-1][0]


def wait_for(query, description):
    deadline = monotonic() + 4
    while monotonic() < deadline:
        if query():
            return
        sleep(0.005)
    raise AssertionError(description)


def installed_journey(flow, env, root, count, *, stage_restart=False, restore=False,
                      held_bypass=False):
    workspace = root / "campaign"
    destination = root / "target.sqlite"
    profile = root / "profile.json"
    source = root / "source"
    first = 20_000
    daily_rows = [
        [(f"order:{n}", n) for n in range(10_000)],
        [("order:0", 10), ("order:1", 11), ("new", 20)],
        [],
        [("order:0", 10), ("order:1", 11)],
        [("order:0", 30), ("new", 40)],
    ] + [[] for _ in range(count - 5)]
    if stage_restart:
        daily_rows.append(b'{"not":"the pinned row array"}')
    snapshot = write_source(
        source, range(first, first + len(daily_rows)), daily_rows,
        pad_first=32 * 1024 * 1024 if stage_restart else 0,
    )
    requested = len(daily_rows)
    stage_bytes = (64 if stage_restart else 1) * 1024 * 1024

    def run(*args, refused=False):
        result = subprocess.run(
            [flow, *map(str, args)], cwd=root, env=env, capture_output=True, check=False,
        )
        if refused:
            require(result.returncode != 0 and not result.stdout, (args, result.stdout))
            return None
        require(result.returncode == 0, result.stderr.decode())
        return json.loads(result.stdout)

    def call(operation, *args):
        return run("backfill", operation, profile, *args)

    space = run("capture", "init", workspace)
    identity = run("backfill", "init-target", destination)["identity"]
    request_page = 3 if restore else 17
    options = {
        "workspace": str(workspace),
        "source": str(source),
        "target_path": str(destination),
        "destination_identity": identity,
        "target_scope": {
            "namespace": space["namespace"], "consumer": "daily-merge", "target": "orders-table",
            "target_incarnation": "original", "generation": 1,
        },
        "campaign": {
            "version": 1, "name": "orders-history", "first_day": first, "last_day": first + requested - 1,
            "source_snapshot": snapshot, "reprocessing": "all_selected",
            "ordering": "previous_day_from_scope_origin",
            "admission": {
                "request_page_days": request_page, "max_active_fetches": 2, "max_unsettled_stage_days": 3,
                "max_stage_bytes_per_day": stage_bytes,
                "max_unsettled_stage_bytes": 3 * stage_bytes,
            },
        },
    }
    private(profile, json.dumps(options).encode())
    campaign = call("provision")
    require(campaign["requested"] == requested, campaign)
    db_path = workspace / "native.sqlite"
    with closing(sqlite3.connect(db_path)) as native:
        require(native.execute("SELECT count(*) FROM trigger_request_intent").fetchone() == (0,),
                "provision eagerly created request intents")
    position = call("inspect")["position"]
    require(position["queued_through"] == 0 and position["stage_capacity"] == 3, position)
    queued = call("queue")["queued_through"]
    require(queued == min(requested, request_page), queued)

    if stage_restart:
        proof = source / "1.proof.json"
        away = source / "offline-proof.json"
        proof.rename(away)
        unavailable = subprocess.run(
            [flow, "backfill", "stage", profile, "1"], cwd=root, env=env, capture_output=True,
        )
        require(unavailable.returncode != 0, "missing proof was accepted")
        failed_read = call("inspect")["members"][1]
        require(failed_read["stage_state"] == "ready" and failed_read["stage_commit"] is None,
                "finished source error did not return the same reservation")
        away.rename(proof)
        deadline_ms = interrupt_stage(flow, env, root, profile, db_path)
        require(call("stage", 0)["status"] == "unsettled", "live lease was bypassed")
        require(call("stage", 1)["receipt"]["completion"]["fence"]["epoch"] == 2,
                "source repair did not reuse the original logical stage")
        require(call("inspect")["position"]["active_fetch_reservations"] == 1,
                "lost worker duplicated or released the day reservation")
        sleep(max(0, (deadline_ms - time_ns() // 1_000_000) / 1000) + 0.03)

    fetchers = [
        subprocess.Popen([flow, "backfill", "stage", profile, str(index)], cwd=root,
                         env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        for index in [0, 1]
    ]
    staged = []
    for fetcher in fetchers:
        out, err = fetcher.communicate(timeout=30)
        require(fetcher.returncode == 0, err.decode())
        staged.append(json.loads(out))
    if stage_restart:
        require(staged[0]["receipt"]["completion"]["fence"]["epoch"] == 2,
                "replacement stage did not accept under a fresh fence")
    require(staged[0]["artifact"]["bytes"] > 4096, "unexpected stock snapshot cap")
    require(call("apply", 1)["status"] == "waiting", "later day bypassed the first")

    # Block the destination until native authorization is committed, then
    # block native acknowledgement until the real destination receipt exists.
    # No product hook or clock injection participates.
    with closing(sqlite3.connect(destination)) as target_guard, closing(sqlite3.connect(db_path)) as native_guard:
        target_guard.execute("BEGIN IMMEDIATE")
        apply = subprocess.Popen(
            [flow, "backfill", "apply", profile, "0"], cwd=root, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True,
        )
        try:
            wait_for(lambda: native_guard.execute(
                "SELECT count(*) FROM attempt WHERE dispatch_gate = 'authorized'"
            ).fetchone()[0] == 1, "apply never reached the protected destination boundary")
            native_guard.execute("BEGIN IMMEDIATE")
            target_guard.commit()
            with closing(sqlite3.connect(destination)) as observed:
                wait_for(lambda: observed.execute(
                    "SELECT count(*) FROM target_receipt WHERE day = ?", (first,),
                ).fetchone()[0] == 1, "destination did not commit the original operation")
                require(observed.execute("SELECT count(*) FROM target_rows").fetchone() == (10_000,),
                        "destination did not apply the multirow input")
            os.killpg(apply.pid, signal.SIGKILL)
            apply.communicate(timeout=10)
        finally:
            if apply.poll() is None:
                os.killpg(apply.pid, signal.SIGKILL)
                apply.communicate(timeout=10)
            native_guard.rollback()
    hold = call("hold", 0)
    require(hold["status"] == "held", hold)
    progress = call("inspect")["members"]
    require(progress[0]["apply_state"] == "cancel_held" and progress[1]["apply_state"] is None,
            "paged inspection lost the native hold or attributed an unadmitted apply")
    require(call("stage", 2)["status"] == "completed_empty", "hold prevented independent stage")
    require(call("stage", 3)["status"] == "waiting", "staging backlog limit was not honored")
    require(call("apply", 1)["status"] == "waiting", "held earlier apply let its successor dispatch")
    require(call("apply", 2)["status"] == "waiting", "empty day advanced the ordered prefix")
    if held_bypass:
        check_held_bypass(flow, env, root, run, call, options, db_path, destination, hold)
    source_offline = root / "offline-source"
    source.rename(source_offline)
    cas = workspace / "cas"
    offline_cas = workspace / "offline-cas"
    if stage_restart:
        cas.rename(offline_cas)
    require(call("stage", 0) == staged[0] and call("stage", 1) == staged[1],
            "reopened stage refetched or changed its exact result")
    if stage_restart:
        offline_cas.rename(cas)
    recovered = call("recover", 0)
    require(recovered["status"] == "settled" and recovered["receipt"]["completion"]["fence"]["attempt"]
            == hold["attempt"], recovered)
    require(call("recover", 0) == recovered, "original recovery did not replay")
    later = call("apply", 1)
    require(later["confirmation"]["changed_rows"] == 3, "did not apply later updates")
    empty = call("apply", 2)
    require(empty["status"] == "settled" and "confirmation" not in empty,
            "empty stage did not settle cleanly without a destination receipt")
    source_offline.rename(source)
    applied = {0: recovered, 1: later, 2: empty}
    for index in range(3, count):
        if queued == index:
            queued = call("queue")["queued_through"]
        require(call("stage", index)["status"] == ("staged" if index in (3, 4) else "completed_empty"),
                f"stage {index} did not accept")
        settled = call("apply", index)
        require(settled["status"] == "settled", settled)
        if restore:
            applied[index] = settled
        if index == 3:
            require(settled["confirmation"]["changed_rows"] == 0,
                    "nonempty no-change input did not receive exact confirmation")
    if stage_restart:
        rejected = call("stage", count)
        require(rejected["status"] == "failed" and rejected["reason"] == "invalid_pinned_rows",
                rejected)
        require(call("inspect", count)["members"][0]["stage_succeeded"] is False,
                "inspection did not distinguish the accepted stage failure")
        (source / f"{count}.json").unlink()
        require(call("stage", count) == rejected and call("apply", count)["status"] == "waiting",
                "a definitive pinned-data rejection did not replay or permitted an apply")
    final = call("inspect", count - 1)
    require(final["position"]["settled_through"] == count and final["next"] is None, final)
    call("cancel", "work-finished")
    require(call("inspect")["position"]["cancel_reason"] == "work-finished", "cancellation was not retained")
    with closing(sqlite3.connect(destination)) as target:
        require(target.execute("SELECT day FROM target_receipt ORDER BY day").fetchall() ==
                [(first + i,) for i in [0, 1, 3, 4]], "incorrect destination operation set")
        require(target.execute("SELECT value FROM target_rows WHERE key = 'order:0'").fetchone() ==
                (30,), "destination final state reflects incorrect order")
    if restore:
        restore_and_inspect(run, root, options, count, applied)
    print(f"installed campaign settled {count} days; original hold and receipts verified")


def repair_state(db_path, destination):
    """Native admission, acceptance and destination facts a refused command could change."""
    with closing(sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True)) as native:
        tables = {
            table: native.execute(f"SELECT * FROM {table} ORDER BY 1, 2, 3").fetchall()
            for table in ("invocation", "attempt", "accepted", "write_reservation", "consumed_input",
                          "daily_campaign", "daily_campaign_stage", "daily_campaign_stage_repair",
                          "daily_campaign_apply")
        }
    with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as target:
        tables["target_receipt"] = target.execute("SELECT * FROM target_receipt ORDER BY 1").fetchall()
        tables["target_rows"] = target.execute("SELECT * FROM target_rows ORDER BY 1").fetchall()
        tables["target_binding"] = target.execute("SELECT * FROM target_binding").fetchall()
    return tables


def repair_journey(flow, env, root):
    """R32-W24: selected later days cannot bypass a definitively failed day;
    an explicit owner repair re-enables ordered resume and keeps the failure."""
    workspace = root / "campaign"
    destination = root / "target.sqlite"
    profile = root / "profile.json"
    source = root / "source"
    first = 20_000
    pinned_invalid = b'{"not":"the pinned row array"}'
    daily_rows = [
        [("order:0", 1), ("order:1", 1)],
        pinned_invalid,
        [("order:0", 3)],
        [],
        [("order:1", 4)],
    ]
    snapshot = write_source(source, range(first, first + len(daily_rows)), daily_rows)

    def run(*args, refused=False):
        result = subprocess.run(
            [flow, *map(str, args)], cwd=root, env=env, capture_output=True, check=False,
        )
        if refused:
            # A product refusal, not a command-line parse failure.
            require(result.returncode != 0 and not result.stdout
                    and b"usage:" not in result.stderr, (args, result.stdout, result.stderr))
            return None
        require(result.returncode == 0, result.stderr.decode())
        return json.loads(result.stdout)

    def call(operation, *args, path=profile):
        return run("backfill", operation, path, *args)

    space = run("capture", "init", workspace)
    identity = run("backfill", "init-target", destination)["identity"]
    options = {
        "workspace": str(workspace),
        "source": str(source),
        "target_path": str(destination),
        "destination_identity": identity,
        "target_scope": {
            "namespace": space["namespace"], "consumer": "daily-merge", "target": "orders-table",
            "target_incarnation": "original", "generation": 1,
        },
        "campaign": {
            "version": 1, "name": "orders-history", "first_day": first,
            "last_day": first + len(daily_rows) - 1,
            "source_snapshot": snapshot, "reprocessing": "all_selected",
            "ordering": "previous_day_from_scope_origin",
            "admission": {
                "request_page_days": 17, "max_active_fetches": 2, "max_unsettled_stage_days": 3,
                "max_stage_bytes_per_day": 1024 * 1024, "max_unsettled_stage_bytes": 3 * 1024 * 1024,
            },
        },
    }
    private(profile, json.dumps(options).encode())
    db_path = workspace / "native.sqlite"
    require(call("provision")["requested"] == 5, "campaign was not provisioned")
    require(call("queue")["queued_through"] == 5, "campaign page was not queued")
    staged0 = call("stage", 0)
    failed = call("stage", 1)
    require(failed["status"] == "failed" and failed["reason"] == "invalid_pinned_rows", failed)
    failed_commit = failed["receipt"]["completion"]["commit"]
    staged2 = call("stage", 2)
    require(staged0["status"] == staged2["status"] == "staged", (staged0, staged2))
    require(call("stage", 3)["status"] == "waiting", "staging window ignored the unsettled day")
    applied0 = call("apply", 0)
    require(applied0["status"] == "settled" and applied0["confirmation"]["changed_rows"] == 2, applied0)
    staged3 = call("stage", 3)
    require(staged3["status"] == "completed_empty", staged3)

    # Selected later days cannot bypass the required failed day.
    blocked = repair_state(db_path, destination)
    for index in (1, 2, 3):
        require(call("apply", index)["status"] == "waiting", f"day {index} bypassed the failed day")
    require(call("stage", 1) == failed, "the definitive failure did not replay")
    require(call("stage", 4)["status"] == "waiting", "the failed day released its staging slot")
    later = root / "later-selection.json"
    private(later, json.dumps({**options, "campaign": {
        **options["campaign"], "name": "orders-history-later", "first_day": first + 2}}).encode())
    run("backfill", "provision", later, refused=True)
    for operation, operands in (("queue", []), ("stage", [0]), ("apply", [0])):
        run("backfill", operation, later, *operands, refused=True)
    require(repair_state(db_path, destination) == blocked,
            "a blocked apply or later-day selection changed admission or the destination")

    # Only an exact owner authorization for the failed commit can repair it.
    corrected = json.dumps([{"key": "order:0", "value": 2}, {"key": "order:1", "value": 2},
                            {"key": "fix", "value": 7}], separators=(",", ":")).encode()
    replacement = root / "day-1-corrected.json"
    private(replacement, corrected)
    invalid_copy = root / "day-1-invalid.json"
    private(invalid_copy, pinned_invalid)
    other = root / "day-1-other.json"
    private(other, b'[{"key":"order:0","value":99}]')
    authorization = {"failed_stage_commit": failed_commit, "replacement": digest(corrected),
                     "actor": "local-owner", "reason": "corrected-vendor-export"}

    def authorize(label, mode=0o600, **changes):
        path = root / f"repair-{label}.json"
        private(path, json.dumps({**authorization, **changes}).encode())
        os.chmod(path, mode)
        return path

    exact = authorize("exact")
    refusals = [
        (1, authorize("day-0-commit", failed_stage_commit=staged0["receipt"]["completion"]["commit"]),
         replacement),
        (2, authorize("day-2-commit", failed_stage_commit=staged2["receipt"]["completion"]["commit"]),
         replacement),
        (2, exact, replacement),
        (0, exact, replacement),
        (1, exact, other),
        (1, authorize("invalid-rows", replacement=digest(pinned_invalid)), invalid_copy),
        (1, authorize("unknown-field", extra="x"), replacement),
        (1, authorize("shared", mode=0o644), replacement),
    ]
    for index, path, data in refusals:
        run("backfill", "repair", profile, index, path, data, refused=True)
        require(repair_state(db_path, destination) == blocked, f"refused repair {path.name} wrote state")

    repaired = call("repair", 1, exact, replacement)
    require(repaired["status"] == "repaired" and repaired["failed_receipt"] == failed["receipt"]
            and repaired["authorization"] == authorization, repaired)
    stage1 = repaired["stage"]
    require(stage1["status"] == "staged" and stage1["artifact"]["digest"] == digest(corrected)
            and stage1["receipt"]["completion"]["commit"] != failed_commit
            and stage1["receipt"]["completion"]["fence"]["invocation"]
            != failed["receipt"]["completion"]["fence"]["invocation"], stage1)
    replacement.rename(root / "offline-replacement.json")
    require(call("repair", 1, exact, replacement) == repaired, "exact repair did not replay")
    run("backfill", "repair", profile, 1, authorize("second", reason="another-export"),
        root / "offline-replacement.json", refused=True)
    require(call("stage", 1) == stage1, "stage did not return the accepted repair")

    # History keeps the original failure beside the repair.
    member = call("inspect", 1)["members"][0]
    require(member["stage_commit"] == failed_commit and member["stage_succeeded"] is False
            and member["repair"] == {"authorization": authorization, "state": "accepted",
                                     "stage_commit": stage1["receipt"]["completion"]["commit"]},
            member)
    with closing(sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True)) as native:
        require(native.execute("SELECT succeeded FROM accepted WHERE commit_id = ?",
                               (failed_commit,)).fetchone() == (0,), "failed receipt was rewritten")
        require(native.execute("SELECT count(*) FROM daily_campaign_stage").fetchone() == (4,),
                "the repair replaced the original stage row")

    # Resume re-evaluates the repaired day first. Unaffected accepted days
    # keep their original receipts without rereading the source.
    source.rename(root / "offline-source")
    require(call("stage", 0) == staged0 and call("stage", 2) == staged2 and call("stage", 3) == staged3,
            "an unaffected day was refetched or changed")
    require(call("apply", 2)["status"] == "waiting", "day 2 bypassed its repaired predecessor")
    applied1 = call("apply", 1)
    require(applied1["status"] == "settled" and applied1["stage_receipt"] == stage1["receipt"]
            and applied1["confirmation"]["changed_rows"] == 3, applied1)
    require(call("apply", 0) == applied0, "the earlier accepted apply changed")
    applied2 = call("apply", 2)
    require(applied2["stage_receipt"] == staged2["receipt"]
            and applied2["confirmation"]["changed_rows"] == 1, applied2)
    require(call("apply", 3) == {"status": "settled", "stage_receipt": staged3["receipt"]},
            "completed-empty day did not settle on its original receipt")
    (root / "offline-source").rename(source)
    require(call("stage", 4)["status"] == "staged" and call("apply", 4)["status"] == "settled",
            "the last day did not resume")
    final = call("inspect")
    require(final["position"]["settled_through"] == 5 and final["position"]["active_fetch_reservations"] == 0,
            final)
    require([m["stage_succeeded"] for m in final["members"]] == [True, False, True, True, True]
            and [("repair" in m) for m in final["members"]] == [False, True, False, False, False],
            final["members"])
    with closing(sqlite3.connect(destination)) as target:
        require(target.execute("SELECT day FROM target_receipt ORDER BY day").fetchall() ==
                [(first + i,) for i in (0, 1, 2, 4)], "incorrect destination operation set")
        require(target.execute("SELECT key, value FROM target_rows ORDER BY key").fetchall() ==
                [("fix", 7), ("order:0", 3), ("order:1", 4)], "destination did not apply in order")
    # Inactive restore does not carry repair evidence yet: the recovery
    # preview refuses status and deactivation, and the campaign stays usable.
    with closing(sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True)) as native:
        incarnation, = native.execute("SELECT incarnation FROM deployment").fetchone()
    settled = repair_state(db_path, destination)
    run("recovery-status", "--db", db_path, refused=True)
    run("recovery-deactivate", "--db", db_path, "--expect-incarnation", incarnation, refused=True)
    require(repair_state(db_path, destination) == settled, "refused recovery changed state")
    call("cancel", "work-finished")
    require(call("inspect")["position"]["cancel_reason"] == "work-finished", "campaign became unusable")
    print("installed stage repair: later days waited, exact repair resumed in order, failure retained")

def predecessor_journey(wheel, flow, env, root):
    """R32-W21/W22, P27/P28: a declared prior-day condition decides later days
    as configured, from separate installed processes and installations."""
    # A second installation of the same wheel acts as another node's client.
    other_root = root / "other-node"
    other_root.mkdir(mode=0o700)
    other_flow, other_env = install_sqlite_venv(other_root, wheel)
    pinned_invalid = b'{"not":"the pinned row array"}'
    rows = [("order:0", 1), ("order:1", 1)]

    def campaign(label, daily_rows, policy):
        base = root / label
        base.mkdir(mode=0o700)
        first = 20_000
        snapshot = write_source(base / "source", range(first, first + len(daily_rows)), daily_rows)

        def run(*args, refused=False, node=None):
            binary, environment = (other_flow, other_env) if node == "other" else (flow, env)
            result = subprocess.run(
                [binary, *map(str, args)], cwd=base, env=environment, capture_output=True,
                check=False,
            )
            if refused:
                require(result.returncode != 0 and not result.stdout
                        and b"usage:" not in result.stderr, (args, result.stdout, result.stderr))
                return None
            require(result.returncode == 0, result.stderr.decode())
            return json.loads(result.stdout)

        space = run("capture", "init", base / "campaign")
        destination = base / "target.sqlite"
        identity = run("backfill", "init-target", destination)["identity"]
        options = {
            "workspace": str(base / "campaign"), "source": str(base / "source"),
            "target_path": str(destination), "destination_identity": identity,
            "target_scope": {
                "namespace": space["namespace"], "consumer": "daily-merge", "target": "orders-table",
                "target_incarnation": "original", "generation": 1,
            },
            "campaign": {
                "version": 1, "name": f"orders-{label}", "first_day": first,
                "last_day": first + len(daily_rows) - 1,
                "source_snapshot": snapshot, "reprocessing": "all_selected",
                "ordering": "previous_day_from_scope_origin",
                "admission": {
                    "request_page_days": 17, "max_active_fetches": 2,
                    "max_unsettled_stage_days": 3, "max_stage_bytes_per_day": 1024 * 1024,
                    "max_unsettled_stage_bytes": 3 * 1024 * 1024,
                },
                **({"predecessor": policy} if policy is not None else {}),
            },
        }
        profile = base / "profile.json"
        private(profile, json.dumps(options).encode())

        def call(operation, *args, node=None):
            return run("backfill", operation, profile, *args, node=node)

        require(call("provision")["requested"] == len(daily_rows), label)
        require(call("queue")["queued_through"] == len(daily_rows), label)

        def inspect():
            report = call("inspect")
            members = report["members"]
            while report["next"] is not None:
                report = call("inspect", report["next"])
                members.extend(report["members"])
            return report["position"], members

        def receipts():
            with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as target:
                return [day - first for (day,) in
                        target.execute("SELECT day FROM target_receipt ORDER BY day")]

        return base, options, run, call, inspect, receipts

    def race(base, operation, index, expected):
        """Fresh processes from both installations decide the same day."""
        racers = [
            subprocess.Popen([binary, "backfill", operation, base / "profile.json", str(index)],
                             cwd=base, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            for binary, environment in ((flow, env), (other_flow, other_env), (flow, env))
        ]
        for racer in racers:
            out, err = racer.communicate(timeout=60)
            require(racer.returncode == 0 and json.loads(out) == expected,
                    f"racing {operation} {index}: {out!r} {err!r}")

    def policy(satisfied_by, on_unsatisfied):
        return {"satisfied_by": satisfied_by, "on_unsatisfied": on_unsatisfied}

    def no_apply(base, index):
        with closing(sqlite3.connect(f"{(base / 'campaign' / 'native.sqlite').as_uri()}?mode=ro",
                                     uri=True)) as native:
            return native.execute("SELECT count(*) FROM daily_campaign_apply WHERE member_index = ?",
                                  (index,)).fetchone() == (0,)

    # An unknown action, condition or field is refused before any native write.
    base, options, run, _, _, _ = campaign("refused", [rows], None)
    for bad in (policy("task_success", "retry"), policy("data", "skip"),
                {**policy("task_success", "skip"), "seed": True}):
        edited = base / "bad.json"
        edited.unlink(missing_ok=True)
        private(edited, json.dumps({**options, "campaign": {
            **options["campaign"], "name": "orders-bad", "predecessor": bad}}).encode())
        run("backfill", "provision", edited, refused=True)

    # Failed prior day (W21/P27): wait, skip or fail before execution.
    failing = [rows, pinned_invalid, [("order:0", 3)], [], [("order:1", 4)]]
    for action in ("wait_for_repair", "skip", "fail_before_execution"):
        declared = policy("task_success", action)
        base, options, run, call, inspect, receipts = campaign(f"failed-{action}", failing, declared)
        staged = [call("stage", 0), call("stage", 1), call("stage", 2)]
        require(staged[1]["status"] == "failed", staged[1])
        failed_commit = staged[1]["receipt"]["completion"]["commit"]
        # A later day cannot be decided before its predecessor settles.
        require(call("apply", 2, node="other") == {"status": "waiting",
                "stage_receipt": staged[2]["receipt"]}, f"{action}: day 2 bypassed the order")
        require(call("apply", 0)["status"] == "settled", action)
        if action == "wait_for_repair":
            for index in (1, 2, 3):
                require(call("apply", index, node="other")["status"] == "waiting",
                        f"wait: day {index} did not wait")
            position, members = inspect()
            require(position["settled_through"] == 1
                    and all("disposition" not in m for m in members), members)
            require(receipts() == [0] and no_apply(base, 1) and no_apply(base, 2), "wait applied")
            continue
        outcome = "skipped" if action == "skip" else "failed_before_execution"
        stage_failed = {"outcome": "stage_failed", "stage_commit": failed_commit}
        require(call("apply", 1) == {"status": "stage_failed", "disposition": stage_failed},
                f"{action}: the failed day did not settle as failed")
        # The settled failure is no longer repairable into another history.
        authorization = base / "authorization.json"
        replacement = base / "day-1-corrected.json"
        private(replacement, b"[]")
        private(authorization, json.dumps({
            "failed_stage_commit": failed_commit, "replacement": digest(b"[]"),
            "actor": "local-owner", "reason": "late-repair"}).encode())
        call_refused = run("backfill", "repair", base / "profile.json", 1, authorization,
                           replacement, refused=True)
        require(call_refused is None, "late repair accepted")
        predecessor = {"index": 1, "day": 20_001, "satisfied_by": "task_success",
                       "evidence": {"basis": "stage_failed", "stage_commit": failed_commit}}
        expected2 = {"status": outcome, "disposition": {"outcome": outcome, "predecessor": predecessor}}
        race(base, "apply", 2, expected2)
        for index in (3, 4):
            cascaded = {"index": index - 1, "day": 20_000 + index - 1, "satisfied_by": "task_success",
                        "evidence": {"basis": outcome}}
            require(call("apply", index, node="other" if index == 3 else None) ==
                    {"status": outcome, "disposition": {"outcome": outcome, "predecessor": cascaded}},
                    f"{action}: day {index} did not cascade")
        require(call("apply", 2) == expected2, f"{action}: replay changed the decision")
        position, members = inspect()
        require(position["settled_through"] == 5, position)
        require([m.get("disposition", {}).get("outcome") for m in members] ==
                [None, "stage_failed", outcome, outcome, outcome], members)
        require(members[2]["stage_succeeded"] is True and members[2]["apply_state"] is None
                and members[4]["stage_state"] is None, members)
        require(receipts() == [0] and all(no_apply(base, i) for i in (1, 2, 3, 4)),
                f"{action}: user code ran for a later day")
        # The retained declaration pins the policy; a different one is refused.
        edited = base / "edited.json"
        other_action = "skip" if action == "fail_before_execution" else "fail_before_execution"
        private(edited, json.dumps({**options, "campaign": {
            **options["campaign"], "predecessor": policy("task_success", other_action)}}).encode())
        run("backfill", "apply", edited, 2, refused=True)
        run("backfill", "inspect", edited, refused=True)

    # Empty prior day (W22/P28): execution versus materialization conditions.
    empty_first = [[], [], [("order:0", 5)], [("order:1", 6)]]
    for satisfied_by, action in (("task_success", "fail_before_execution"),
                                 ("materialization", "wait_for_repair"),
                                 ("materialization", "skip"),
                                 ("materialization", "fail_before_execution")):
        base, options, run, call, inspect, receipts = campaign(
            f"empty-{satisfied_by}-{action}", empty_first, policy(satisfied_by, action))
        staged = [call("stage", index) for index in range(3)]
        require([s["status"] for s in staged] == ["completed_empty", "completed_empty", "staged"],
                staged)
        require(call("apply", 0) == {"status": "settled", "stage_receipt": staged[0]["receipt"]},
                "origin day did not settle")
        empty0 = {"index": 0, "day": 20_000, "satisfied_by": satisfied_by,
                  "evidence": {"basis": "completed_empty",
                               "stage_commit": staged[0]["receipt"]["completion"]["commit"]}}
        if satisfied_by == "task_success":
            require(call("apply", 1, node="other") ==
                    {"status": "settled", "stage_receipt": staged[1]["receipt"]}, "empty day 1")
            applied = call("apply", 2)
            require(applied["status"] == "settled" and applied["confirmation"]["changed_rows"] == 1,
                    applied)
            require(call("stage", 3)["status"] == "staged"
                    and call("apply", 3, node="other")["status"] == "settled", "day 3")
            require(receipts() == [2, 3] and inspect()[0]["settled_through"] == 4,
                    "task success did not apply after the empty day")
        elif action == "wait_for_repair":
            for node in (None, "other"):
                require(call("apply", 1, node=node) == {"status": "waiting", "predecessor": empty0},
                        "materialization did not wait on the empty day")
            require(call("apply", 2)["status"] == "waiting", "day 2 bypassed day 1")
            position, members = inspect()
            require(position["settled_through"] == 1
                    and all("disposition" not in m for m in members), members)
            require(receipts() == [] and no_apply(base, 2), "wait applied")
        else:
            outcome = "skipped" if action == "skip" else "failed_before_execution"
            require(call("apply", 1) == {"status": outcome, "disposition": {
                "outcome": outcome, "predecessor": empty0}}, f"{action}: empty day 1")
            cascaded = {"index": 1, "day": 20_001, "satisfied_by": satisfied_by,
                        "evidence": {"basis": outcome}}
            race(base, "apply", 2, {"status": outcome, "disposition": {
                "outcome": outcome, "predecessor": cascaded}})
            position, members = inspect()
            require(position["settled_through"] == 3
                    and [m.get("disposition", {}).get("outcome") for m in members] ==
                    [None, outcome, outcome, None], members)
            require(receipts() == [] and no_apply(base, 2), f"{action}: day 2 applied")
    print("installed prior-day policy: failed and empty predecessors waited, skipped or failed "
          "before execution as declared across processes and installations")


def held_state(db_path, destination):
    """Every native admission and destination fact a bypass could change."""
    with closing(sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True)) as native:
        tables = {
            table: native.execute(f"SELECT * FROM {table} ORDER BY 1, 2, 3").fetchall()
            for table in ("invocation", "attempt", "write_reservation", "daily_campaign",
                          "daily_campaign_apply", "accepted", "consumed_input")
        }
    with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as target:
        tables["target_receipt"] = target.execute("SELECT * FROM target_receipt ORDER BY 1").fetchall()
        tables["target_rows"] = target.execute(
            "SELECT count(*), sum(value) FROM target_rows").fetchall()
        tables["target_binding"] = target.execute("SELECT * FROM target_binding").fetchall()
    return tables


def check_held_bypass(flow, env, root, run, call, options, db_path, destination, hold):
    """R32-W15 on the installed campaign: no rerun or new backfill repeats the held apply."""
    retained = held_state(db_path, destination)
    held = {"status": "held", "invocation": hold["invocation"]}

    # Rerun the same held day from fresh processes, sequentially and concurrently.
    require(call("apply", 0) == held and call("apply", 0) == held,
            "a repeated apply did not return the original hold")
    racers = [
        subprocess.Popen([flow, "backfill", "apply", root / "profile.json", "0"], cwd=root,
                         env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        for _ in range(3)
    ]
    for racer in racers:
        out, err = racer.communicate(timeout=30)
        require(racer.returncode == 0 and json.loads(out) == held,
                f"a concurrent apply bypassed the hold: {out!r} {err!r}")
    require(held_state(db_path, destination) == retained,
            "a rerun of the held apply changed admission or the destination")

    # A new backfill over the same target scope is a new campaign and run
    # identity. Edited definitions and a different scope alias are new runs too.
    def profile(label, **campaign):
        path = root / f"{label}.json"
        private(path, json.dumps({
            **options, "campaign": {**options["campaign"], **campaign},
        }).encode())
        return path

    scope = options["target_scope"]
    alias = root / "alias.json"
    private(alias, json.dumps({
        **options, "campaign": {**options["campaign"], "name": "orders-history-alias"},
        "target_scope": {**scope, "generation": scope["generation"] + 1},
    }).encode())
    attempts = {
        "new campaign": profile("new-campaign", name="orders-history-repeat"),
        "edited admission": profile("edited-admission", admission={
            **options["campaign"]["admission"], "request_page_days": 1}),
        "edited range": profile("edited-range", last_day=options["campaign"]["first_day"]),
        "scope alias": alias,
    }
    for label, path in attempts.items():
        run("backfill", "provision", path, refused=True)
        for operation, operands in (("queue", []), ("stage", [0]), ("apply", [0]), ("recover", [0])):
            run("backfill", operation, path, *operands, refused=True)
        require(held_state(db_path, destination) == retained,
                f"{label}: a new backfill changed admission or the destination")

    # Replaying the explicit operator hold returns the original attempt.
    require(call("hold", 0) == hold, "an explicit hold replay changed the original attempt")
    require(held_state(db_path, destination) == retained, "hold replay changed admission")
    print("held apply: rerun, concurrent rerun, new and edited backfills refused; hold unchanged")


def restore_and_inspect(run, root, options, count, applied):
    workspace = Path(options["workspace"])
    db = workspace / "native.sqlite"
    cas = workspace / "cas"
    target = Path(options["target_path"])
    target_bytes = target.read_bytes()
    target.rename(root / "offline-target.sqlite")
    Path(options["source"]).rename(root / "offline-source")
    backup = root / "restored"
    backup.mkdir(mode=0o700)
    restored = backup / "native.sqlite"
    active = run("recovery-status", "--db", db)
    require(active["active"], active)
    expected = ["--expect-incarnation", active["incarnation"]]
    copy = ["recovery-copy", "--db", db, *expected, "--target-db", restored]
    artifacts = ["--artifact-root", cas]
    run(*copy, *artifacts, refused=True)
    require(run("recovery-deactivate", "--db", db, *expected) == {**active, "active": False},
            "original authority was not fenced")
    run(*copy, refused=True)
    require(not restored.exists(), "refused copy published a database")
    inactive = run(*copy, *artifacts)
    require(inactive.pop("source_incarnation") == active["incarnation"], inactive)
    require(not inactive["active"] and inactive["incarnation"] != active["incarnation"]
            and inactive["namespace"] == active["namespace"], inactive)
    restored_args = ["--db", restored, "--expect-incarnation", inactive["incarnation"]]
    run("recovery-validate", "--db", restored, *expected, *artifacts, refused=True)
    require(run("recovery-validate", *restored_args, *artifacts) == inactive,
            "copied history could not be verified under its new identity")
    run("recovery-activate", *restored_args, *artifacts, refused=True)
    run("recovery-activate", "--db", db, *expected, *artifacts, refused=True)
    # Inspection uses only the restored database and original profile pins.
    # Keep the source, destination and CAS unavailable while exercising it.
    cas.rename(workspace / "offline-cas")
    profile = root / "restored-profile.json"
    private(profile, json.dumps({**options, "workspace": str(backup)}).encode())
    restored_digest = digest(restored.read_bytes())
    report = run("backfill", "inspect", profile)
    members = report["members"]
    while report["next"] is not None:
        report = run("backfill", "inspect", profile, report["next"])
        members.extend(report["members"])
    require(len(members) == count and report["position"]["settled_through"] == count, report)
    for index, member in enumerate(members):
        evidence = member["settled_evidence"]
        stage = evidence["stage_receipt"]["completion"]
        require(stage["commit"] == member["stage_commit"]
                and stage["fence"]["deployment"]["incarnation"] == active["incarnation"], member)
        original = applied[index]
        require(evidence["stage_receipt"] == original["stage_receipt"], evidence)
        if "confirmation" not in original:
            require(evidence["stage"] == {"coverage": "completed_empty"}
                    and evidence["destination_receipt"] is None and evidence["confirmation"] is None, evidence)
        else:
            require(evidence["stage"]["coverage"] == "artifact"
                    and evidence["destination_receipt"] == original["receipt"]
                    and evidence["confirmation"] == original["confirmation"], evidence)
    for operation, operands in [("queue", []), ("stage", [0]), ("apply", [0]), ("recover", [0])]:
        run("backfill", operation, profile, *operands, refused=True)
    # Provision against a real unbound destination to exercise the early
    # inactive refusal before opening or binding it.
    fresh = root / "unbound.sqlite"
    identity = run("backfill", "init-target", fresh)["identity"]
    unbound = root / "unbound-profile.json"
    private(unbound, json.dumps({
        **options, "workspace": str(backup), "target_path": str(fresh), "destination_identity": identity,
    }).encode())
    run("backfill", "provision", unbound, refused=True)
    with closing(sqlite3.connect(fresh)) as db_check:
        require(db_check.execute("SELECT scope FROM target_binding").fetchone() == (None,),
                "inactive provision bound a destination")
    require(run("recovery-status", "--db", restored) == inactive
            and digest(restored.read_bytes()) == restored_digest, "stopped inspection changed history")
    require((root / "offline-target.sqlite").read_bytes() == target_bytes and not target.exists(),
            "inactive recovery touched the original destination")
    print("installed inactive restore: original apply, empty and no-change evidence inspected offline")


def interrupt_stage(flow, env, root, profile, db_path):
    process = subprocess.Popen(
        [flow, "backfill", "stage", profile, "0"], cwd=root, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True,
    )
    with sqlite3.connect(db_path) as guard:
        query = """SELECT a.deadline FROM daily_campaign_stage s JOIN attempt a USING(run, revision, task)
            WHERE s.member_index=0 AND s.stage_commit IS NULL AND a.state='dispatch'"""
        try:
            wait_for(lambda: guard.execute(query).fetchone(), "fetch did not reach its native lease")
            guard.execute("BEGIN IMMEDIATE")
            row = guard.execute(query).fetchone()
            require(row is not None, "fetch settled before the pre-acceptance interruption")
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate(timeout=10)
            return row[0]
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.communicate(timeout=10)
            guard.rollback()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--large", action="store_true", help="settle one 1,000-day campaign")
    treatment = parser.add_mutually_exclusive_group()
    treatment.add_argument("--stage-restart", action="store_true", help="kill a fetch and wait for its real lease")
    treatment.add_argument("--restore", action="store_true", help="copy and inspect the settled campaign offline")
    treatment.add_argument("--held-bypass", action="store_true",
                           help="rerun and provision new backfills over the held apply")
    treatment.add_argument("--stage-repair", action="store_true",
                           help="block later days on a failed stage, then repair it explicitly")
    treatment.add_argument("--prior-day-policy", action="store_true",
                           help="decide later days by a declared failed or empty predecessor policy")
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="rf-daily-campaign-") as directory:
        root = Path(directory)
        flow, env = install_sqlite_venv(root, wheel)
        if args.stage_repair:
            repair_journey(flow, env, root)
            return
        if args.prior_day_policy:
            predecessor_journey(wheel, flow, env, root)
            return
        installed_journey(flow, env, root, 1_000 if args.large else 5,
                          stage_restart=args.stage_restart, restore=args.restore,
                          held_bypass=args.held_bypass)


if __name__ == "__main__":
    main()
