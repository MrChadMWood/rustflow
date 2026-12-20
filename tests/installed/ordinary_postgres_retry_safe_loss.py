"""Exercise opted-in runner loss on the installed PostgreSQL preview.

A plan that declares replay-safe loss keeps its earlier route (a legacy facet
until migration stage 5). A plan without the declaration now runs on the
execution engine, whose default Hold of a lost lease is exercised by
`ordinary_fault_boundaries --backend-loss --postgres` and `--paused-worker`;
this lane's old-schema default-Hold journey returns with stage 5's engine
recovery of lost attempts.
"""

import argparse
import json
import re
import shutil
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import sleep

from local_preview import NO_VALUE, ROOT, check_report, require
from ordinary_recovery import copy_postgres
from ordinary_renewal import loss_authoring, now_ms
from ordinary_resume import lose_runner
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE


def expand_plan(source, authored, changed, *, yaml):
    # Fill the stock retained plan to 64 tasks, with blocked candidates between
    # the original consumer and the independent tail.
    waiting = [f"waiting_{index:02d}" for index in range(60)]
    if yaml:
        entries = "".join(
            f"  {name}:\n"
            f"    callable: tasks.{name}\n"
            "    inputs:\n"
            "      value: {task: producer, output: result}\n"
            for name in waiting
        )
    else:
        entries = ""
    bodies = "".join(
        ("\n\n" if yaml else '\n\n@task(inputs={"value": "producer"})\n')
        + f"def {name}(value):\n    return value\n"
        for name in waiting
    )
    if yaml:
        with source.open("a", encoding="utf-8") as stream:
            stream.write(bodies)
    else:
        entries = bodies
    return authored + entries, changed + entries, waiting


def ready_scans(pg):
    # Observe the ordinary authoritative SQL at the disposable server. This
    # distinguishes actual worker paging from the old one-read-per-plan path.
    logs = subprocess.run(
        [*pg.docker, "logs", pg.name], capture_output=True, text=True, timeout=10, check=True,
    ).stderr
    return [
        (task, int(limit))
        for task, limit in re.findall(
            r"LOG:  execute [^\n]*: -- Bound queued candidates before checking their predecessor evidence\.\n"
            r"(?:\t[^\n]*\n)*"
            r"[^\n]*DETAIL:  parameters: \$1 = '[^']*', \$2 = '[^']*', \$3 = '([^']*)', \$4 = '(\d+)'",
            logs,
        )
    ]


def snapshot(pg, db):
    return json.loads(pg.sql(db, """
        SELECT json_build_object(
            'pins', (SELECT jsonb_object_agg(task, jsonb_build_array(
                run, revision, definition, inputs, predecessors, retry_safe,
                ordinary_retry_delay_ms, deadline_at_ms)) FROM flow_native_v1.invocation),
            'authority', (SELECT incarnation FROM flow_native_v1.deployment),
            'attempts', (SELECT jsonb_object_agg(task, history) FROM (
                SELECT a.task, jsonb_agg(jsonb_build_array(a.id, a.epoch, w.deployment,
                    a.worker, a.deadline_ms, a.state) ORDER BY a.epoch) AS history
                FROM flow_native_v1.attempt a
                JOIN flow_native_v1.worker w ON w.incarnation = a.worker
                GROUP BY a.task) attempts),
            'receipts', (SELECT jsonb_object_agg(task, to_jsonb(c)) FROM flow_native_v1.acceptance c),
            'workers', (SELECT count(*) FROM flow_native_v1.worker))
    """))


def resume_across_pages(pg, db, resume, original_attempt):
    previous_scans = len(ready_scans(pg))
    pg.sql("postgres", f"ALTER DATABASE {db} SET log_statement = 'all'")
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            result = executor.submit(resume)
            while True:
                if result.done():
                    result.result()
                    raise AssertionError("runner drained before settling the original attempt")
                observed = snapshot(pg, db)
                assert now_ms() < original_attempt[-2], (
                    "independent receipt must become visible while the original attempt is live"
                )
                assert observed["attempts"]["producer"] == [original_attempt]
                if "z_independent" in observed["receipts"]:
                    break
                sleep(0.05)
            output = result.result()
    finally:
        pg.sql("postgres", f"ALTER DATABASE {db} RESET log_statement")
    scans = ready_scans(pg)[previous_scans:]
    # The first page is all blocked, so the cursor advances. The independent
    # tail runs from the second page, whose window is read again after the
    # attempt; only once that sweep ends does a fresh sweep start at the first
    # key (local-preview.md, bounded ordinary plans).
    assert scans[:4] == [("", 32), ("waiting_30", 32), ("waiting_30", 32), ("", 32)], (
        "installed runner did not traverse the all-blocked page, re-read the window"
        " after its attempt and start a fresh sweep",
        scans[:6],
    )
    return output


def loss_journey(pg, *, opted_in, yaml, ready_sweep):
    db = "retry_safe_loss" if opted_in else "default_hold"
    pg.sql("postgres", f"CREATE DATABASE {db}")
    cwd = pg.root / db
    cwd.mkdir()
    source = cwd / "tasks.py"
    authoring_file, authored, changed, options = loss_authoring(source, opted_in=opted_in, yaml=yaml)
    waiting = []
    if ready_sweep:
        authored, changed, waiting = expand_plan(source, authored, changed, yaml=yaml)
        authoring_file.write_text(authored, encoding="utf-8")
    env = pg.flow_env(db)
    args = [source, "--postgres", "--workers", "1", *options]

    def call(*argv, code=0):
        return pg.command(str(argv[0]), [pg.flow, *argv], cwd=cwd, env=env, code=code, timeout=55)

    lost = None

    def before_kill():
        nonlocal lost
        lost = snapshot(pg, db)
        [first] = lost["attempts"]["producer"]
        assert first[1] == 1 and first[-1] == "active"
        assert set(lost["receipts"]) == {"a_seed"}
        assert lost["pins"]["producer"][4:] == [["a_seed"], opted_in, None, None]

    lose_runner([pg.flow, "run", *args], cwd, env, pg.flow, before_kill, held_task="producer")
    [first] = lost["attempts"]["producer"]
    assert snapshot(pg, db) == lost
    deadline = first[-2]
    if opted_in:
        started = pg.sql(db, "SELECT pg_postmaster_start_time()")
        pg.crash_and_reopen()
        assert pg.sql(db, "SELECT pg_postmaster_start_time()") != started
        # All runners were stopped across the database restart; no wake could
        # start recovery. The reopened engine must supervise the retained lease.
        assert snapshot(pg, db) == lost
        assert now_ms() < deadline, "server restart did not leave a live lease to poll"
        print("PostgreSQL restarted with the original retry-safe lease still live", flush=True)
    pending = ("pending", NO_VALUE)
    seed = ("succeeded", False)
    check_report(call("inspect", "--postgres"), {
        "a_seed": seed, "producer": pending, "consumer": pending, "z_independent": pending,
        **dict.fromkeys(waiting, pending),
    })
    # Flip only the immutable loss declaration, under both initial policies.
    authoring_file.write_text(changed, encoding="utf-8")
    call("resume", *args, code=2)
    assert snapshot(pg, db) == lost
    authoring_file.write_text(authored, encoding="utf-8")

    reopened_at = now_ms()
    assert reopened_at < deadline
    expected = {
        "a_seed": seed,
        "producer": ("succeeded", 99) if opted_in else ("held", NO_VALUE),
        "consumer": ("succeeded", 99) if opted_in else ("blocked", NO_VALUE),
        "z_independent": ("succeeded", 42),
    }
    expected.update(dict.fromkeys(waiting, expected["consumer"]))
    code = 0 if opted_in else 1

    def resume():
        return call("resume", *args, code=code)

    output = resume_across_pages(pg, db, resume, first) if ready_sweep else resume()
    report = check_report(output, expected)
    settled = snapshot(pg, db)
    attempts = settled["attempts"]
    receipts = settled["receipts"]
    assert reopened_at <= int((cwd / "independent.ms").read_text()) < deadline <= now_ms()
    assert settled["pins"] == lost["pins"] and settled["authority"] == lost["authority"]
    assert receipts["a_seed"] == lost["receipts"]["a_seed"]
    assert attempts["a_seed"] == lost["attempts"]["a_seed"]
    [independent] = attempts["z_independent"]
    assert independent[1:3] == [1, first[2]] and independent[-1] == "complete"
    assert attempts["producer"][0] == [*first[:-1], "expired" if opted_in else "held"]
    if opted_in:
        _, replacement = attempts["producer"]
        assert replacement[0] != first[0] and replacement[1:3] == [2, first[2]]
        assert replacement[3] != first[3] and replacement[-1] == "complete"
        assert deadline <= int((cwd / "return.ms").read_text()) < replacement[-2]
        assert receipts["producer"]["attempt"] == replacement[0]
        assert receipts["producer"]["revision"] == lost["pins"]["producer"][1]
        assert set(receipts) == set(expected)
        for task in ["consumer", *waiting]:
            [child] = attempts[task]
            assert child[1:3] == [1, first[2]] and child[-1] == "complete"
            assert receipts[task]["attempt"] == child[0]
    else:
        assert len(attempts["producer"]) == 1
        assert not attempts.keys() & {"consumer", *waiting}
        assert set(receipts) == {"a_seed", "z_independent"}

    assert check_report(call("inspect", "--postgres"), expected) == report
    assert check_report(call("resume", *args, code=code), expected) == report
    after = snapshot(pg, db)
    # Reopening can register another worker, but must not change any work.
    assert {k: v for k, v in after.items() if k != "workers"} == {
        k: v for k, v in settled.items() if k != "workers"
    }
    effects = {"a_seed": 1, "producer": 1, "late_return": 1, "z_independent": 1}
    if opted_in:
        effects.update(producer=2, late_return=2, consumer=1)
    assert {p.stem: p.read_bytes() for p in cwd.glob("*.effect")} == {
        name: b"once\n" * count for name, count in effects.items()
    }
    if opted_in:
        assert not call(
            "catalog", "ordinary-upstream", "--postgres", "a_seed",
            receipts["a_seed"]["attempt"], code=2,
        )
        refuse_restore(pg, db, after["authority"])
    print(f"{db}: original prerequisite and independent progress; producer ended at epoch {len(attempts['producer'])}")


def refuse_restore(pg, source, authority):
    target = "quarantined_retry_safe"
    pg.sql("postgres", f"CREATE DATABASE {target}")
    copy_postgres(pg, source, target)
    pg.sql(target, "UPDATE flow_native_v1.deployment SET active = false")
    before = pg.snapshot(target)
    for operation in ("validate", "activate"):
        assert not pg.command(
            "refuse opted-in restore", [
                pg.flow, f"recovery-{operation}", "--postgres", "--expect-incarnation", authority,
            ],
            env=pg.flow_env(target), code=2,
        )
    assert pg.snapshot(target) == before


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    parser.add_argument("--yaml", action="store_true", help="declare the same policy in YAML")
    parser.add_argument("--ready-sweep", action="store_true", help="exercise a full 64-task retained plan")
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    docker = shutil.which("docker")
    require(docker and wheel.suffix == ".whl" and not wheel.is_relative_to(ROOT),
            "use a compatible external wheel and cached Docker image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-loss-") as directory:
        pg = Journey(Path(directory), Path(docker))
        pg.install(wheel)
        with pg.server(args.image, persistent=True) as version:
            loss_journey(pg, opted_in=True, yaml=args.yaml, ready_sweep=args.ready_sweep)
    print(f"PASS installed PostgreSQL {version} {'YAML' if args.yaml else 'Python'} runner loss: {wheel}")


if __name__ == "__main__":
    main()
