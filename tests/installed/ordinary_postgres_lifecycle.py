"""Exercise expanded repair and linked restart on an installed PostgreSQL wheel."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from time import monotonic, time_ns

from local_preview import FIXTURES, NO_VALUE, ROOT, check_report, require
from ordinary_cancel import check_ack
from ordinary_postgres_rerun import facts
from ordinary_repair import replace_once
from ordinary_resume import lose_runner
from ordinary_renewal import wait_for
from ordinary_rerun import check_plan, install
from postgres_preview import Journey, _hold_worker_commit_ready

OLD_TAIL = b'    raise ValueError("original B deliberately fails")\n'
NEW_TAIL = b"    return 73\n"
HELD = "AA_held"


def check_effects(cwd, counts, *, interrupted=False):
    expected = {name: (name.encode() + b"\n") * n for name, n in counts.items()}
    if interrupted:
        expected.update({HELD: b"once\n", "late_return": b"once\n"})
    actual = {path.stem: path.read_bytes() for path in cwd.glob("*.effect")}
    require(actual == expected, f"unexpected or repeated task effects: {actual}")


def check_lifecycle(journey):
    cwd = journey.root / "work"
    operator = journey.root / "operator"
    cwd.mkdir()
    operator.mkdir()
    source, edit, imports = (
        cwd / name for name in ("original.py", "edited.py", "source-imports")
    )
    exact = (FIXTURES / "postgres_lifecycle.py").read_bytes()
    edited = replace_once(exact, OLD_TAIL, NEW_TAIL)
    source.write_bytes(exact)
    edit.write_bytes(edited)
    parent, target = "lifecycle_source", "lifecycle_target"
    for db in (parent, target):
        journey.sql("postgres", f"CREATE DATABASE {db}")
    empty = journey.snapshot(target)
    parent_env, target_env = (journey.flow_env(db) for db in (parent, target))
    flow = journey.flow

    def invoke(label, argv, *, code=0, on_target=False, at=cwd):
        return journey.command(
            label, argv, cwd=at, env=target_env if on_target else parent_env, code=code
        )

    check_report(
        invoke("original failed DAG", journey.run_args(source), code=1),
        {
            "A": ("succeeded", None),
            HELD: ("succeeded", 17),
            "AA_held_child": ("succeeded", None),
            "B": ("failed", NO_VALUE),
            "C": ("blocked", NO_VALUE),
            "D": ("succeeded", -9),
            "P": ("succeeded", False),
            "Upstream": ("failed", NO_VALUE),
            "Z_sibling": ("blocked", NO_VALUE),
        },
    )
    effects = dict.fromkeys(("A", "AA_held_child", "B", "D", "P", "Upstream"), 1)
    check_effects(cwd, effects)
    imported = imports.read_bytes()
    require(imported, "import probe missed original execution")
    parent_before = journey.snapshot(parent)
    identity, run, revision, receipts = facts(journey, parent)
    (cwd / "ready").touch()

    selection = ["--task", "B", "--task", "A", "--include-downstream"]
    repair = ["--repair-task", "B", "--repair-source", edit]
    down = [flow, "rerun", source, "--postgres", "--workers", "1", *selection, *repair]
    rerun = [*down, "--include-upstream"]
    execute = ["--target-database", target]

    def check_preflight():
        require(journey.snapshot(parent) == parent_before, "preflight mutated parent")
        require(journey.snapshot(target) == empty, "preflight mutated fresh target")
        require(imports.read_bytes() == imported, "preflight imported task source")
        check_effects(cwd, effects)

    def refuse_launch(label, command=rerun):
        for mode in (["--dry-run"], execute):
            require(not invoke(label, [*command, *mode], code=2), f"{label}: report")
            check_preflight()

    # Downstream reaches C, which still needs the failed control prerequisite.
    # Upstream expansion adds only that prerequisite, not its sibling consumer.
    refuse_launch("downstream alone lacks Upstream", down)
    for label, old, new in (
        (
            "repair changes omitted producer",
            b'return Path("different-value").exists()',
            b"return False",
        ),
        (
            "repair changes B declaration",
            b'"flag": "P"})',
            b'"flag": "P"}, after=["D"])',
        ),
    ):
        edit.write_bytes(replace_once(edited, old, new))
        refuse_launch(label)
    edit.write_bytes(edited)
    source.write_bytes(exact + b"\n# same declarations, different original bytes\n")
    refuse_launch("repaired launch with drifted original")
    source.write_bytes(exact)

    dry = json.loads(invoke("preview expanded repair", [*rerun, "--dry-run"]))
    lineage = dry["rerun"].copy()
    require(
        dry["rerun"].pop("repair")
        == {
            "task": "B",
            "source_digest": "sha256:" + hashlib.sha256(edited).hexdigest(),
        },
        "preview did not pin the exact edited bytes",
    )
    # Compare membership here; execution must preserve the ordered lineage.
    dry["rerun"]["selected"] = sorted(dry["rerun"]["selected"])
    check_plan(
        dry,
        identity,
        revision,
        ["A", HELD, "AA_held_child", "B", "C", "Upstream"],
        {"B": {"P": receipts["P"]}},
    )
    check_preflight()

    def hold():
        check_ack(
            invoke(
                "fence live task",
                [flow, "cancel", HELD, "--postgres"],
                on_target=True,
                at=operator,
            ),
            HELD,
            "held",
        )
        require(not (cwd / "late_return.effect").exists(), "body passed the closed gate")

    # One worker accepts A, then visits the earlier-sorting AA_held before B.
    # The body survives the runner long enough to produce a fenced late result.
    (cwd / "gate").touch()
    lose_runner([*rerun, *execute], cwd, parent_env, flow, hold, held_task=HELD)
    (cwd / "gate").unlink()
    (cwd / "different-value").touch()  # Recomputing A or P would now change the value.
    effects["A"] += 1
    check_effects(cwd, effects, interrupted=True)
    require(journey.snapshot(parent) == parent_before, "launch changed parent history")

    # Keep the original history but disallow even read-only connections to it.
    journey.sql("postgres", f"ALTER DATABASE {parent} WITH ALLOW_CONNECTIONS false")
    allow_connections = journey.sql(
        "postgres", f"SELECT datallowconn FROM pg_database WHERE datname = '{parent}'"
    )
    parent_sessions = journey.sql(
        "postgres", f"SELECT count(*) FROM pg_stat_activity WHERE datname = '{parent}'"
    )
    require(
        allow_connections.strip() == "f" and parent_sessions.strip() == "0",
        "parent must have no live connections and reject new ones",
    )

    accepted_or_held = {
        "A": ("succeeded", None),
        HELD: ("held", NO_VALUE),
        "AA_held_child": ("blocked", NO_VALUE),
    }
    pending = dict.fromkeys(("B", "C", "Upstream"), ("pending", NO_VALUE))
    inspect = [flow, "inspect", "--postgres"]
    resume = [flow, "resume-linked", source, "--postgres", "--workers", "2"]
    resume_repaired = [*resume, "--repair-source", edit]

    def check_linked(stdout, expected):
        report = json.loads(stdout)
        tasks = report.copy()
        require(tasks.pop("rerun") == lineage, "linked lineage changed from the preview")
        check_report(json.dumps(tasks), expected)
        return report

    def held_attempt():
        return json.loads(
            journey.sql(
                target,
                "SELECT to_jsonb(attempt) FROM flow_native_v1.attempt "
                f"WHERE task = '{HELD}'",
            )
        )

    before = journey.snapshot(target)
    imported = imports.read_bytes()
    interrupted = check_linked(
        invoke("inspect interrupted target", inspect, on_target=True, at=operator),
        {**accepted_or_held, **pending},
    )
    target_id, target_run, target_revision, target_receipts = facts(journey, target)
    held = held_attempt()
    require(
        target_id["namespace"] == identity["namespace"]
        and target_id["incarnation"] != identity["incarnation"]
        and target_run == run
        and target_revision == lineage["revision"]
        and target_receipts.keys() == {"A"}
        and held["state"] == "held"
        and held["epoch"] == 1,
        "interrupted target lacks its own linked identity, A receipt, or fenced attempt",
    )

    def unchanged(label):
        require(journey.snapshot(target) == before, f"{label}: mutated target")
        require(imports.read_bytes() == imported, f"{label}: imported task source")
        check_effects(cwd, effects, interrupted=True)

    def refuse_resume(label, command=resume_repaired):
        require(not invoke(label, command, on_target=True, code=2), f"{label}: report")
        unchanged(label)

    unchanged("inspect interrupted target")
    refuse_resume(
        "ordinary resume refuses linked history", [flow, "resume", source, "--postgres"]
    )
    refuse_resume("missing repair argument", resume)
    source.unlink()
    refuse_resume("missing original bytes")
    source.write_bytes(exact + b"\n# same declarations, different original bytes\n")
    refuse_resume("changed original bytes")
    source.write_bytes(exact)
    edit.unlink()
    refuse_resume("missing edited bytes")
    # Still a valid single-body repair, but not the body pinned at creation.
    edit.write_bytes(replace_once(edited, NEW_TAIL, b"    return 74\n"))
    refuse_resume("different valid repair")
    edit.write_bytes(edited)

    finished = {
        **accepted_or_held,
        "B": ("succeeded", 73),
        "C": ("succeeded", 74),
        "Upstream": ("succeeded", None),
    }
    resumed = check_linked(
        invoke("resume without parent access", resume_repaired, on_target=True, code=1),
        finished,
    )
    require(
        all(resumed["tasks"][task] == interrupted["tasks"][task] for task in accepted_or_held),
        "resume changed an accepted task, a hold, or its blocked child",
    )
    final_id, final_run, final_revision, final_receipts = facts(journey, target)
    require(
        (final_id, final_run, final_revision) == (target_id, target_run, target_revision)
        and final_receipts.keys() == {"A", *pending}
        and final_receipts["A"] == target_receipts["A"]
        and held_attempt() == held,
        "resume replaced a linked identity, prior acceptance, or fenced attempt",
    )
    for task in pending:
        effects[task] = effects.get(task, 0) + 1
    check_effects(cwd, effects, interrupted=True)
    require(
        imports.read_bytes().startswith(imported + b"imported\n"),
        "resume executed no source",
    )

    source.unlink()
    edit.unlink()
    before, imported = journey.snapshot(target), imports.read_bytes()
    require(
        check_linked(
            invoke("source-free inspect", inspect, on_target=True, at=operator), finished
        )
        == resumed,
        "source-free inspection changed the durable report",
    )
    unchanged("source-free inspect")
    require(not any(operator.iterdir()), "operator commands created local files")
    journey.sql("postgres", f"ALTER DATABASE {parent} WITH ALLOW_CONNECTIONS true")
    require(journey.snapshot(parent) == parent_before, "continuation rewrote parent history")


def check_renewable_route(journey, route):
    cwd = journey.root / route
    cwd.mkdir()
    source = cwd / "dag.py"
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    materialization = route == "materialization"
    options = 'assets=["example:rows"]' if materialization else 'output_codec="json"'
    result = 'b"exact rows"' if materialization else '{"answer": 42}'
    source.write_text(f"""\
from pathlib import Path
from time import monotonic, sleep
from flow_sdk.local import task

@task({options})
def producer():
    with Path("body").open("a", encoding="utf-8") as effect:
        effect.write("once\\n")
    until = monotonic() + 65
    while not Path("release").exists():
        assert monotonic() < until
        sleep(0.03)
    return {result}
""", encoding="utf-8")
    storage = ["--postgres", "--artifact-root", cas]
    db = f"lifetime_{route}"
    journey.sql("postgres", f"CREATE DATABASE {db}")
    args = [journey.flow, "materialize" if materialization else "run", source, *storage]
    env = journey.flow_env(db)
    if route == "linked":
        parent = db
        (cwd / "release").touch()
        journey.command("run original JSON graph", args, cwd=cwd, env=env)
        baseline = journey.snapshot(parent)
        (cwd / "release").unlink()
        (cwd / "body").unlink()
        db = "lifetime_linked_target"
        journey.sql("postgres", f"CREATE DATABASE {db}")
        args = [journey.flow, "rerun", source, *storage, "--task", "producer", "--target-database", db]
    sql = "SELECT id, epoch, deadline_ms FROM flow_native_v1.attempt WHERE task='producer'"

    def dispatch():
        return journey.sql(db, sql).strip().split("|")

    started = monotonic()
    with subprocess.Popen(args, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        try:
            wait_for((cwd / "body").exists, process, "first dispatch", 8)
            original = dispatch()
            wait_for(lambda: time_ns() // 1_000_000 > int(original[2]) and dispatch() != original,
                     process, "same invocation beyond the first lease", 45)
            renewed = dispatch()
            require(renewed[:2] == original[:2] and original[1] == "1"
                    and int(renewed[2]) > int(original[2]), "the original fence did not renew")
            (cwd / "release").touch()
            raw, err = process.communicate(timeout=12)
            require(process.returncode == 0, f"{route} completion refused: {err.decode()}")
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=5)
    result = json.loads(raw)
    require((cwd / "body").read_text() == "once\n", "producer body repeated")
    archived = journey.sql(db, """
        SELECT json_build_array(t.id, t.epoch, a.commit_id, convert_from(t.preview_completion, 'UTF8'))
        FROM flow_native_v1.attempt t JOIN flow_native_v1.acceptance a ON a.attempt = t.id
    """).strip()
    attempt, epoch, commit, prepared = json.loads(archived)
    require([attempt, str(epoch)] == original[:2] and json.loads(prepared)["completion"]["commit"] == commit,
            "acceptance did not keep the original prepared fence and commit")
    before = journey.snapshot(db)
    source.unlink()
    inspect = (["inspect-materialization", "example:rows"] if materialization else ["inspect"])
    reopened = journey.command("read original receipt without source", [journey.flow, *inspect, "--postgres"],
                               cwd=cwd, env=journey.flow_env(db))
    require(json.loads(reopened) == result and journey.snapshot(db) == before, "inspection changed retained history")
    if route == "linked":
        require(journey.snapshot(parent) == baseline, "selected execution changed the original run")
    print(f"{route}: retained the original prepared and accepted fence after {monotonic() - started:.2f}s")


def check_materialization_ack(journey):
    db = "materialization_ack"
    journey.sql("postgres", f"CREATE DATABASE {db}")
    cwd = journey.root / db
    cwd.mkdir()
    source = cwd / "dag.py"
    source.write_text("""\
from pathlib import Path
from flow_sdk.local import task

@task(assets=["example:rows"])
def producer():
    with Path("body").open("a", encoding="utf-8") as effect:
        effect.write("once\\n")
    return b"exact rows"
""", encoding="utf-8")
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    offline = cwd / "offline"
    with _hold_worker_commit_ready(
        journey, "acceptance", route="materialization", commit_number=4,
        before_reply=lambda: cas.rename(offline),
    ) as (address, ready, retired):
        raw = journey.command(
            "materialize after final acceptance acknowledgment loss",
            [journey.flow, "materialize", source, "--postgres", "--artifact-root", cas],
            cwd=cwd, env=journey.flow_env(db, address=f"host='{address}'"), timeout=10,
        )
        require(ready.is_set() and retired.wait(1) and offline.is_dir(), "final ACK was not withheld")
    result = json.loads(raw)
    pin, receipt = json.loads(journey.sql(db, """
        SELECT json_build_array(convert_from(t.preview_completion,'UTF8'), a.commit_id)
        FROM flow_native_v1.attempt t JOIN flow_native_v1.acceptance a ON a.attempt = t.id
    """))
    require(json.loads(pin)["completion"]["commit"] == receipt
            and result["materialization"]["commit"] == receipt, "report replaced the original receipt")
    source.unlink()
    reopened = journey.command(
        "inspect accepted materialization with source and CAS offline",
        [journey.flow, "inspect-materialization", "example:rows", "--postgres"],
        cwd=cwd, env=journey.flow_env(db),
    )
    require(json.loads(reopened) == result and (cwd / "body").read_text() == "once\n",
            "offline inspection changed the receipt or repeated execution")
    print("Materialization resolved a lost final acknowledgment without reopening its CAS.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached PostgreSQL 16 Docker image"
    )
    parser.add_argument("--lifetime", action="store_true", help="exercise renewable JSON, linked and materialization paths")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker")
    if docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-linked-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            require(
                len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                "set TMPDIR to a shorter path for Unix sockets",
            )
            journey = Journey(root, Path(docker).resolve())
            install(root, wheel, journey.env)
            with journey.server(args.image) as version:
                if args.lifetime:
                    with ThreadPoolExecutor(max_workers=3) as pool:
                        list(pool.map(lambda route: check_renewable_route(journey, route),
                                      ("fresh", "linked", "materialization")))
                    check_materialization_ack(journey)
                else:
                    check_lifecycle(journey)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed ordinary lifecycle (PostgreSQL): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary lifecycle (PostgreSQL {version}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
