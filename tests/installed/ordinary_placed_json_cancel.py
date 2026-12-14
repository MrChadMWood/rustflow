"""Verify source-free cancellation of configured built-in JSON tasks."""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import ROOT, require
from ordinary_cancel import SDK_READ, check_ack
from ordinary_objects import check_object
from ordinary_rerun import check_effects
from ordinary_resume import wait_for
from ordinary_retry import now_ms, wait_until_eligible
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE

DELAY = 7000
DAG = f"""\
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import RetryTask, task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as out:
        out.write(name + "\\n")


def exact(value):
    assert value == {{"flag": False, "nested": [None, 9007199254740993], "seed": "original" * 65536}}


@task(output_codec="json")
def producer():
    record("producer")
    return {{"flag": False, "nested": [None, 9007199254740993], "seed": Path("seed").read_text() * 65536}}


@task(inputs={{"value": "producer"}}, retry={{"delay_ms": {DELAY}}})
def a_retry(value):
    exact(value)
    record("a_retry")
    if not Path("retry_would_succeed").exists():
        raise RetryTask()
    return 23


@task(inputs={{"value": "producer"}}, output_codec="json")
def b_active(value):
    exact(value)
    record("b_active")
    Path("started").write_bytes(b"once\\n")
    end = monotonic() + 20
    while not Path("release").exists():
        assert monotonic() < end
        sleep(0.01)
    record("returned")
    return {{"late": 99}}


@task(inputs={{"value": "producer"}})
def c_ready(value):
    exact(value)
    record("c_ready")
    return 7


@task(inputs={{"value": "producer"}})
def d_peer(value):
    exact(value)
    record("d_peer")
    return False


@task(after=["b_active"])
def e_blocked():
    record("e_blocked")
"""


def read_cut(journey, db, postgres):
    # Read only. Keep exact receipts and admitted worker identities, but omit
    # live lease clocks, which may be renewed while observing an active worker.
    if postgres:
        return json.loads(journey.sql(db, """
            SELECT json_build_object(
                'head', (SELECT revision FROM flow_native_v1.placement_head WHERE singleton),
                'states', (SELECT json_object_agg(task, json_build_array(state, epoch))
                    FROM flow_native_v1.invocation),
                'attempts', (SELECT json_object_agg(a.task, json_build_array(
                    a.state, a.epoch, a.id, a.worker, w.logical_id, a.placement_revision))
                    FROM flow_native_v1.attempt a JOIN flow_native_v1.worker w ON w.incarnation=a.worker
                    WHERE a.epoch=1),
                'count', (SELECT count(*) FROM flow_native_v1.attempt),
                'retry', (SELECT json_agg(json_build_array(task, epoch, retry_recorded_ms, retry_eligible_ms)
                    ORDER BY task, epoch) FROM flow_native_v1.attempt WHERE retry_recorded_ms IS NOT NULL),
                'receipts', (SELECT json_object_agg(task, to_jsonb(r)) FROM flow_native_v1.acceptance r))
        """))
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        conn.execute("BEGIN")
        return {
            "head": conn.execute("SELECT max(revision) FROM placement_policy").fetchone()[0],
            "states": {task: [state, epoch] for task, state, epoch in
                       conn.execute("SELECT task,state,epoch FROM invocation")},
            "attempts": {task: list(row) for task, *row in conn.execute("""
                SELECT a.task,a.state,a.epoch,a.id,a.worker,w.logical_id,a.placement_revision
                FROM attempt a JOIN worker w ON w.incarnation=a.worker WHERE a.epoch=1
            """)},
            "count": conn.execute("SELECT count(*) FROM attempt").fetchone()[0],
            "retry": [list(row) for row in conn.execute("""
                SELECT task,epoch,failed_at_ms,eligible_at_ms FROM preview_retry_failure ORDER BY task,epoch
            """)],
            "receipts": {row[0]: row[1:] for row in conn.execute("SELECT task,* FROM accepted")},
        }


def check(journey, postgres):
    worker, operator, hidden = (journey.root / name for name in ("worker", "operator", "offline"))
    for directory in (worker, operator, hidden):
        directory.mkdir()
    db = "placed_cancel" if postgres else worker / "run.sqlite"
    if postgres:
        journey.sql("postgres", f"CREATE DATABASE {db}")
    storage = ["--postgres"] if postgres else ["--db", db]
    env = journey.flow_env(db) if postgres else journey.env
    flow = journey.flow
    source, placement, cas = (worker / name for name in ("dag.py", "placement.json", "cas"))
    source.write_text(DAG, encoding="utf-8")
    cas.mkdir(mode=0o700)
    (worker / "seed").write_text("original", encoding="utf-8")

    def place(slot, expected=None):
        policy = {
            "profiles": {slot: {"capabilities": ["json"]}},
            "requires": dict.fromkeys(
                ("a_retry", "b_active", "c_ready", "d_peer", "e_blocked", "producer"), ["json"]
            ),
        }
        if expected is not None:
            policy["expected_revision"] = expected
        placement.write_text(json.dumps(policy), encoding="utf-8")

    def run_args(verb):
        return [flow, verb, source, *storage, "--artifact-root", cas, "--placement", placement]

    def command(label, args, *, cwd=operator, **kwargs):
        return journey.command(label, args, cwd=cwd, env=env, timeout=12, **kwargs)

    def details():
        return json.loads(command("inspect without source", [flow, "inspect", *storage]))

    def cut():
        return read_cut(journey, db, postgres)

    def cancel(name, disposition, *, sdk=False):
        if sdk:
            ack, _ = json.loads(command("SDK cancel and inspect", [
                flow.with_name("python"), "-I", "-c", SDK_READ, name, *storage,
            ]))
            stdout = json.dumps(ack)
        else:
            stdout = command("CLI cancel", [flow, "cancel", name, *storage])
        check_ack(stdout, name, disposition)

    place("original")
    with subprocess.Popen(run_args("run"), cwd=worker, env=env, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE) as old:
        try:
            wait_for(worker / "started", old)
            first = details()
            before = cut()
            require(before["head"] == first["placement_revision"] == 1
                    and set(before["attempts"]) == {"producer", "a_retry", "b_active"}
                    and before["count"] == 3 and set(before["receipts"]) == {"producer"}
                    and before["states"]["c_ready"] == ["ready", 0]
                    and first["tasks"]["c_ready"] == {"status": "pending"},
                    "expected a live fence and a never-dispatched eligible target")
            active = before["attempts"]["b_active"]
            require(active[:2] == ["active" if postgres else "dispatch", 1]
                    and active[-2:] == ["original", 1], "wrong original active fence")
            [[task, epoch, failed, due]] = before["retry"]
            require([task, epoch, due - failed] == ["a_retry", 1, DELAY]
                    and first["tasks"]["a_retry"] == {"status": "retry_waiting", "eligible_at_ms": due},
                    "expected exact original retry schedule")
            blob = check_object(first["tasks"]["producer"], "json", cas)
            exact = blob.read_bytes()
            for path in (source, placement, cas):
                path.rename(hidden / path.name)
            try:
                cancel("c_ready", "cancelled_before_dispatch")
                cancel("a_retry", "held", sdk=True)
                cancel("b_active", "held")
                cancel("producer", "already_accepted", sdk=True)
                require(now_ms() < due, "cancellation missed the original retry window")
                held = details()
                for name, status in (("a_retry", "held"), ("b_active", "held"),
                                     ("c_ready", "cancelled"), ("e_blocked", "blocked")):
                    require(held["tasks"][name] == {"status": status}, f"wrong disposition for {name}")
                retained = cut()
                require(retained == {
                    **before,
                    "states": {**before["states"], "a_retry": ["cancel_held", 1],
                               "b_active": ["cancel_held", 1], "c_ready": ["cancelled", 0]},
                    "attempts": {**before["attempts"], "b_active": ["held", *active[1:]]},
                }, "cancellation changed receipt, fence or retry history")
            finally:
                for path in (source, placement, cas):
                    (hidden / path.name).replace(path)

            place("replacement", expected=1)
            (worker / "seed").write_text("wrong if recomputed", encoding="utf-8")
            (worker / "retry_would_succeed").touch()
            saved_blob = hidden / "blob"
            blob.rename(saved_blob)
            try:
                for fault in ("missing", "same-size changed bytes"):
                    if fault == "same-size changed bytes":
                        blob.write_bytes(bytes([exact[0] ^ 1]) + exact[1:])
                        blob.chmod(saved_blob.stat().st_mode & 0o777)
                    require(not command(f"refuse replacement with {fault} input",
                                        run_args("resume"), cwd=worker, code=2,
                                        error="verified bytes in a trusted root"),
                            "bad replacement emitted a report")
                    require(cut() == retained, f"{fault} input changed authority or history")
            finally:
                saved_blob.rename(blob)
            wait_until_eligible(due, max_delay_ms=DELAY)
            report = json.loads(command("replace after the cancelled retry is due", run_args("resume"),
                                        cwd=worker, code=1))
            require(report == {**held, "placement_revision": 2, "tasks": {
                **held["tasks"], "d_peer": report["tasks"]["d_peer"],
            }} and report["tasks"]["d_peer"]["status"] == "succeeded"
                and report["tasks"]["d_peer"]["value"] is False, "replacement outcomes changed")
            require(old.poll() is None, "original worker exited before the late finish")
            check_effects(worker, {"producer": 1, "a_retry": 1, "b_active": 1, "d_peer": 1})
        finally:
            (worker / "release").touch()
        stdout, stderr = old.communicate(timeout=10)
        require(not any(token.encode() in stdout or token.encode() in stderr for token in journey.sentinels),
                "original worker leaked a sentinel")
        # PostgreSQL can observe cancellation during renewal or final
        # acceptance; neither path may publish on the original fence.
        diagnostics = (
            (b"local worker renewal refused by the native fence", b"completion refused by the native fence")
            if postgres else (b"local worker authority could not be confirmed",)
        )
        require(not stdout and old.returncode == 2 and any(message in stderr for message in diagnostics),
                f"expected late publication to stop: {old.returncode}, {stderr!r}")

    final = cut()
    peer = final["attempts"]["d_peer"]
    require(set(final["receipts"]) == {"producer", "d_peer"} and peer[1] == 1
            and peer[-2:] == ["replacement", 2] and peer[3] != active[3]
            and final == {
                **retained, "head": 2, "count": 4,
                "states": {**retained["states"], "d_peer": ["complete" if postgres else "accepted", 1]},
                "attempts": {**retained["attempts"], "d_peer": peer},
                "receipts": {**retained["receipts"], "d_peer": final["receipts"]["d_peer"]},
            }, "replacement or late completion changed retained authority")
    require(blob.read_bytes() == exact, "accepted predecessor bytes changed")
    check_effects(worker, {"producer": 1, "a_retry": 1, "b_active": 1, "d_peer": 1, "returned": 1})
    for path in (source, placement, cas):
        path.rename(hidden / path.name)
    for name, disposition in (("a_retry", "held"), ("b_active", "held"),
                              ("c_ready", "cancelled_before_dispatch"), ("producer", "already_accepted")):
        cancel(name, disposition, sdk=True)
    require(details() == report and cut() == final and not list(operator.iterdir()),
            "source-free replay changed retained disposition or wrote operator files")
    print("Ready cancellation and both holds survived revision 2; "
          "the predecessor receipt and bytes stayed exact and the peer accepted before the old return.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true", help="use disposable socket-only PostgreSQL")
    parser.add_argument("--image", default=POSTGRES_IMAGE, help="cached image for --postgres")
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    require(sys.platform == "linux" and sys.implementation.name == "cpython"
            and wheel.suffix == ".whl" and not wheel.is_relative_to(ROOT), "expected an external Linux CPython wheel")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    with tempfile.TemporaryDirectory(prefix="rf-json-cancel-") as temp:
        root = Path(temp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        docker = shutil.which("docker") if args.postgres else None
        journey = Journey(root, docker)
        journey.install(wheel)
        if args.postgres:
            require(docker is not None, "Docker with a cached PostgreSQL image is required")
            with journey.server(args.image):
                check(journey, True)
        else:
            check(journey, False)
    print(f"PASS installed placed JSON cancellation ({backend}): {wheel}")


if __name__ == "__main__":
    main()
