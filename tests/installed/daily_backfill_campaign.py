"""Exercise the normal installed UTC campaign and exact destination recovery."""

import argparse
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


def write_source(path, first, daily_rows, *, pad_first=0):
    path.mkdir(mode=0o700)
    leaves = []
    for index, rows in enumerate(daily_rows):
        data = rows if isinstance(rows, bytes) else json.dumps(
            [{"key": key, "value": value} for key, value in rows],
            separators=(",", ":"),
        ).encode()
        if index == 0:
            data += b" " * pad_first
        private(path / f"{index}.json", data)
        leaves.append(digest(f"rustflow/utc-snapshot-leaf/v1\0{first + index}\0{digest(data)}".encode()))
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


def installed_journey(flow, env, root, count, *, stage_restart=False):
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
    snapshot = write_source(source, first, daily_rows, pad_first=32 * 1024 * 1024 if stage_restart else 0)
    requested = len(daily_rows)
    stage_bytes = (64 if stage_restart else 1) * 1024 * 1024

    def run(*args):
        result = subprocess.run(
            [flow, *map(str, args)], cwd=root, env=env, capture_output=True, check=False,
        )
        require(result.returncode == 0, result.stderr.decode())
        return json.loads(result.stdout)

    def call(operation, *args):
        return run("backfill", operation, profile, *args)

    space = run("capture", "init", workspace)
    identity = run("backfill", "init-target", destination)["identity"]
    private(profile, json.dumps({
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
                "request_page_days": 17, "max_active_fetches": 2, "max_unsettled_stage_days": 3,
                "max_stage_bytes_per_day": stage_bytes,
                "max_unsettled_stage_bytes": 3 * stage_bytes,
            },
        },
    }).encode())
    campaign = call("provision")
    require(campaign["requested"] == requested, campaign)
    db_path = workspace / "native.sqlite"
    with sqlite3.connect(db_path) as native:
        require(native.execute("SELECT count(*) FROM trigger_request_intent").fetchone() == (0,),
                "provision eagerly created request intents")
    position = call("inspect")["position"]
    require(position["queued_through"] == 0 and position["stage_capacity"] == 3, position)
    queued = call("queue")["queued_through"]
    require(queued == min(requested, 17), queued)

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
    with sqlite3.connect(destination) as target_guard, sqlite3.connect(db_path) as native_guard:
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
            with sqlite3.connect(destination) as observed:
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
    require(call("apply", 1)["confirmation"]["changed_rows"] == 3, "did not apply later updates")
    require("confirmation" not in call("apply", 2), "empty stage claimed a destination receipt")
    source_offline.rename(source)
    for index in range(3, count):
        if queued == index:
            queued = call("queue")["queued_through"]
        require(call("stage", index)["status"] == ("staged" if index in (3, 4) else "completed_empty"),
                f"stage {index} did not accept")
        settled = call("apply", index)
        require(settled["status"] == "settled", settled)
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
    with sqlite3.connect(destination) as target:
        require(target.execute("SELECT day FROM target_receipt ORDER BY day").fetchall() ==
                [(first + i,) for i in [0, 1, 3, 4]], "incorrect destination operation set")
        require(target.execute("SELECT value FROM target_rows WHERE key = 'order:0'").fetchone() ==
                (30,), "destination final state reflects incorrect order")
    print(f"installed campaign settled {count} days; original hold and receipts verified")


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
    parser.add_argument("--stage-restart", action="store_true", help="kill a fetch and wait for its real lease")
    args = parser.parse_args()
    if args.large and args.stage_restart:
        parser.error("select the scale check or stage interruption check")
    wheel = args.wheel.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="rf-daily-campaign-") as directory:
        root = Path(directory)
        flow, env = install_sqlite_venv(root, wheel)
        installed_journey(flow, env, root, 1_000 if args.large else 5, stage_restart=args.stage_restart)


if __name__ == "__main__":
    main()
