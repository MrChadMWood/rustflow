"""Exercise expanded repair and linked restart on an installed PostgreSQL wheel."""

import argparse
import hashlib
from concurrent.futures import ThreadPoolExecutor
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
from pathlib import Path
from time import monotonic, time_ns

from local_preview import FIXTURES, NO_VALUE, ROOT, check_report, require
from ordinary_cancel import check_ack
from ordinary_repair import replace_once
from ordinary_resume import lose_runner
from ordinary_renewal import wait_for
from ordinary_rerun import (
    PARENT,
    EngineStore,
    check_decision,
    check_engine_run,
    engine_rerun,
    install,
)
from postgres_preview import Journey, _hold_worker_commit_ready

OLD_TAIL = b'    raise ValueError("original B deliberately fails")\n'
NEW_TAIL = b"    return 73\n"
HELD = "AA_held"
RUN = "repaired"


def check_effects(cwd, counts, *, interrupted=False):
    expected = {name: (name.encode() + b"\n") * n for name, n in counts.items()}
    if interrupted:
        expected.update({HELD: b"once\n", "late_return": b"once\n"})
    actual = {path.stem: path.read_bytes() for path in cwd.glob("*.effect")}
    require(actual == expected, f"unexpected or repeated task effects: {actual}")


def check_lifecycle(journey):
    """An expanded repair of a failed run continues as a linked run in the
    same deployment: `flow rerun --parent` with the edited source, an
    interrupted launch with a held task, and `flow resume --run-id` with the
    same edited source and without the original one."""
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
    store = EngineStore(cwd, None, postgres=journey, name="lifecycle")
    flow = journey.flow

    def invoke(label, argv, *, code=0, error=None, at=cwd):
        return store.invoke(label, argv, code=code, error=error, cwd=at)

    original = [flow, "run", source, *store.storage, "--workers", "2", "--run-id", PARENT]
    check_engine_run(
        json.loads(invoke("original failed DAG", original, code=1)),
        {
            "A": ("succeeded", None),
            HELD: ("succeeded", 17),
            "AA_held_child": ("succeeded", None),
            "B": ("failed", NO_VALUE),
            "C": ("upstream_failed", NO_VALUE),
            "D": ("succeeded", -9),
            "P": ("succeeded", False),
            "Upstream": ("failed", NO_VALUE),
            "Z_sibling": ("upstream_failed", NO_VALUE),
        },
    )
    effects = dict.fromkeys(("A", "AA_held_child", "B", "D", "P", "Upstream"), 1)
    check_effects(cwd, effects)
    imported = imports.read_bytes()
    require(imported, "import probe missed original execution")
    identity, revision, receipts, _ = store.facts(PARENT)
    parent_rows = store.rows("task, commit_id, status, outcome", "acceptance", "run = ?", PARENT)
    (cwd / "ready").touch()

    seeds = ("B", "A")
    down = engine_rerun(flow, edit, store, *seeds, flags=("--downstream",))
    rerun = [*down, "--upstream"]
    execute = ["--run-id", RUN, "--slots", "1"]
    before = store.snapshot()

    def check_preflight():
        require(store.snapshot() == before, "preflight mutated the deployment")
        require(imports.read_bytes() == imported, "preflight imported task source")
        check_effects(cwd, effects)

    # Downstream reaches C, which still needs the failed control prerequisite.
    for mode in (["--dry-run"], execute):
        invoke("downstream alone lacks Upstream", [*down, *mode], code=2,
               error="RERUN_MISSING_PREREQUISITE")
        check_preflight()

    # Upstream expansion adds only that prerequisite, not its sibling consumer.
    plan = {
        "A": ("run", "selected"),
        HELD: ("run", "downstream"),
        "AA_held_child": ("run", "downstream"),
        "B": ("run", "selected"),
        "C": ("run", "downstream"),
        "D": ("bind", "reused"),
        "P": ("bind", "reused"),
        "Upstream": ("run", "upstream"),
        "Z_sibling": ("skip", "not_selected"),
    }
    check_decision(
        json.loads(invoke("preview expanded repair", [*rerun, "--dry-run"])),
        revision, receipts, plan,
    )
    check_preflight()
    # A changed producer or a changed declaration outside the selection is
    # re-executed, not reused: the decision says which tasks changed.
    for label, old, new, changed in (
        ("repair changes omitted producer",
         b'return Path("different-value").exists()', b"return False",
         {"P": ("run", "changed")}),
        ("repair changes B declaration",
         b'"flag": "P"})', b'"flag": "P"}, after=["D"])', {}),
    ):
        edit.write_bytes(replace_once(edited, old, new))
        check_decision(json.loads(invoke(label, [*rerun, "--dry-run"])),
                       revision, receipts, {**plan, **changed})
        check_preflight()
    edit.write_bytes(edited)

    def hold():
        check_ack(
            invoke(
                "fence live task",
                [flow, "cancel", HELD, *store.storage, "--run-id", RUN],
                at=operator,
            ),
            HELD,
            "held",
        )
        require(not (cwd / "late_return.effect").exists(), "body passed the closed gate")

    # One slot accepts A and Upstream, then visits the earlier-sorting
    # AA_held before B.
    # The body survives the runner long enough to produce a fenced late result.
    (cwd / "gate").touch()
    lose_runner([*rerun, *execute], cwd, store.env, flow, hold, held_task=HELD)
    (cwd / "gate").unlink()
    (cwd / "different-value").touch()  # Recomputing A or P would now change the value.
    effects["A"] += 1
    effects["Upstream"] += 1
    check_effects(cwd, effects, interrupted=True)
    require(
        store.rows("task, commit_id, status, outcome", "acceptance", "run = ?", PARENT)
        == parent_rows and store.facts(PARENT)[1:3] == (revision, receipts),
        "launch changed the parent run",
    )

    accepted_or_held = {
        "A": ("succeeded", None),
        HELD: ("held", NO_VALUE),
        "AA_held_child": ("waiting", NO_VALUE),
        "D": ("succeeded", -9),
        "P": ("succeeded", False),
        "Upstream": ("succeeded", None),
        "Z_sibling": ("skipped", NO_VALUE),
    }
    pending = {"B": ("ready", NO_VALUE), "C": ("waiting", NO_VALUE)}
    inspect = [flow, "inspect", *store.storage, "--run-id", RUN]
    resume = [flow, "resume", edit, *store.storage, "--run-id", RUN, "--workers", "2"]

    def held_attempt():
        return store.rows("id, epoch, state", "attempt", "run = ? AND task = ?", RUN, HELD)

    before = store.snapshot()
    imported = imports.read_bytes()
    interrupted = check_engine_run(
        json.loads(invoke("inspect interrupted run", inspect, at=operator)),
        {**accepted_or_held, **pending},
    )
    linked_identity, linked_revision, linked_receipts, bindings = store.facts(RUN)
    held = held_attempt()
    require(
        linked_identity == identity
        and linked_revision != revision
        and linked_receipts.keys() == {"A", "Upstream"}
        and bindings.keys() == {"D", "P"}
        and len(held) == 1 and held[0][1] == 1 and held[0][2] != "running",
        f"interrupted run lacks its A and Upstream receipts, its bindings or its fenced attempt: {held}",
    )

    def unchanged(label):
        require(store.snapshot() == before, f"{label}: mutated the deployment")
        require(imports.read_bytes() == imported, f"{label}: imported task source")
        check_effects(cwd, effects, interrupted=True)

    def refuse_resume(label, error=None):
        require(not invoke(label, resume, code=2, error=error), f"{label}: report")
        unchanged(label)

    unchanged("inspect interrupted run")
    source.unlink()  # The original source is not needed to continue.
    edit.unlink()
    refuse_resume("missing edited bytes")
    edit.write_bytes(edited + b"\n# same declarations, different bytes\n")
    refuse_resume("changed edited bytes", "ENGINE_RESUME_MISMATCH")
    # Still a valid single-body repair, but not the body the run was made from.
    edit.write_bytes(replace_once(edited, NEW_TAIL, b"    return 74\n"))
    refuse_resume("different valid repair", "ENGINE_RESUME_MISMATCH")
    edit.write_bytes(edited)

    finished = {
        **accepted_or_held,
        "B": ("succeeded", 73),
        "C": ("succeeded", 74),
    }
    resumed = check_engine_run(
        json.loads(invoke("resume the linked run", resume, code=1)), finished,
    )
    require(
        all(resumed["tasks"][task] == interrupted["tasks"][task] for task in accepted_or_held),
        "resume changed an accepted task, a binding, a hold or its waiting child",
    )
    final_identity, final_revision, final_receipts, final_bindings = store.facts(RUN)
    require(
        (final_identity, final_revision, final_bindings)
        == (linked_identity, linked_revision, bindings)
        and final_receipts.keys() == {"A", "Upstream", *pending}
        and all(final_receipts[task] == linked_receipts[task] for task in linked_receipts)
        and held_attempt() == held,
        "resume replaced the linked identity, a prior acceptance or the fenced attempt",
    )
    for task in pending:
        effects[task] = effects.get(task, 0) + 1
    check_effects(cwd, effects, interrupted=True)
    require(
        imports.read_bytes().startswith(imported + b"imported\n"),
        "resume executed no source",
    )

    edit.unlink()
    before, imported = store.snapshot(), imports.read_bytes()
    require(
        json.loads(invoke("source-free inspect", inspect, at=operator)) == resumed,
        "source-free inspection changed the durable report",
    )
    unchanged("source-free inspect")
    require(not any(operator.iterdir()), "operator commands created local files")
    require(
        store.rows("task, commit_id, status, outcome", "acceptance", "run = ?", PARENT)
        == parent_rows,
        "continuation rewrote the parent run",
    )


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
    # Held until the test releases it, never for a fixed time;
    # Path.cwd() raises once the test removed its directory.
    while not Path("release").exists():
        Path.cwd()
        sleep(0.03)
    return {result}
""", encoding="utf-8")
    storage = ["--postgres", "--artifact-root", cas]
    db = f"lifetime_{route}"
    journey.sql("postgres", f"CREATE DATABASE {db}")
    env = journey.flow_env(db)
    if materialization:
        # Asset materialization keeps its own route (stage 6) and schema.
        args = [journey.flow, "materialize", source, *storage]
        sql = "SELECT id, epoch, deadline_ms FROM flow_native_v1.attempt WHERE task='producer'"
        run = None
    else:
        # A JSON value with --artifact-root is an execution-engine run
        # (stage 3); a selected rerun is a new linked run of the same
        # deployment. The engine leases for 15 s and renews the exact
        # attempt while the body runs.
        run = "lifetime" if route == "fresh" else "selected"
        args = [journey.flow, "run", source, *storage, "--run-id", run]
        if route == "linked":
            (cwd / "release").touch()
            parent = json.loads(journey.command("run original JSON graph",
                                                [*args[:-1], "parent"], cwd=cwd, env=env))
            require(parent["tasks"]["producer"]["state"] == "succeeded", f"parent: {parent}")
            parent_rows = journey.sql(db, "SELECT task, commit_id, attempt, status FROM "
                                      "flow_native_v2.acceptance WHERE run = 'parent' ORDER BY task")
            (cwd / "release").unlink()
            (cwd / "body").unlink()
            args = [journey.flow, "rerun", source, *storage, "--parent", "parent",
                    "--from", "producer", "--run-id", run]
        sql = ("SELECT id, epoch, lease_until_ms FROM flow_native_v2.attempt "
               f"WHERE task='producer' AND run='{run}'")

    def dispatch():
        return journey.sql(db, sql).strip().split("|")

    started = monotonic()
    with subprocess.Popen(args, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          start_new_session=True) as process:
        try:
            wait_for((cwd / "body").exists, process, "first dispatch")
            wait_for(lambda: dispatch() != [""], process, "the first attempt row")
            original = dispatch()
            wait_for(lambda: time_ns() // 1_000_000 > int(original[2]) and dispatch() != original,
                     process, "same invocation beyond the first lease")
            renewed = dispatch()
            require(renewed[:2] == original[:2] and original[1] == "1"
                    and int(renewed[2]) > int(original[2]), "the original fence did not renew")
            (cwd / "release").touch()
            raw, err = process.communicate()  # bounded by the command it awaits
            require(process.returncode == 0, f"{route} completion refused: {err.decode()}")
        finally:
            if process.poll() is None:
                # Stop the whole command, its engine and worker included.
                os.killpg(process.pid, signal.SIGKILL)
                process.communicate(timeout=5)
    result = json.loads(raw)
    require((cwd / "body").read_text() == "once\n", "producer body repeated")
    if materialization:
        archived = journey.sql(db, """
            SELECT json_build_array(t.id, t.epoch, a.commit_id, convert_from(t.preview_completion, 'UTF8'))
            FROM flow_native_v1.attempt t JOIN flow_native_v1.acceptance a ON a.attempt = t.id
        """).strip()
        attempt, epoch, commit, prepared = json.loads(archived)
        require([attempt, str(epoch)] == original[:2]
                and json.loads(prepared)["completion"]["commit"] == commit,
                "acceptance did not keep the original prepared fence and commit")
        inspect = ["inspect-materialization", "example:rows"]
    else:
        archived = journey.sql(db, f"""
            SELECT json_build_array(t.id, t.epoch, t.commit_id, a.commit_id, a.status)
            FROM flow_native_v2.attempt t JOIN flow_native_v2.acceptance a ON a.attempt = t.id
            WHERE a.run = '{run}'
        """).strip()
        attempt, epoch, fenced, commit, status = json.loads(archived)
        require([attempt, str(epoch)] == original[:2] and fenced == commit and status == "succeeded",
                "acceptance did not keep the original attempt, fence and commit")
        if route == "linked":
            decided = {row["task"]: row for row in result["decision"]["tasks"]}
            require(decided["producer"]["action"] == "run", f"rerun decision: {result}")
            result = result["report"]
        # A JSON-codec value is reported by its encoded bytes' identity.
        encoded = b'{"answer":42}'
        output = result["tasks"]["producer"].get("outputs", {}).get("return", {})
        require(output.get("representation") == "inline" and output.get("size") == len(encoded)
                and output.get("digest") == "sha256:" + hashlib.sha256(encoded).hexdigest()
                and result["tasks"]["producer"]["attempts"] == 1, f"{route} result: {result}")
        inspect = ["inspect", "--run-id", run]
    before = journey.snapshot(db)
    source.unlink()
    reopened = journey.command("read original receipt without source", [journey.flow, *inspect, "--postgres"],
                               cwd=cwd, env=journey.flow_env(db))
    require(json.loads(reopened) == result and journey.snapshot(db) == before, "inspection changed retained history")
    if route == "linked":
        require(journey.sql(db, "SELECT task, commit_id, attempt, status FROM flow_native_v2.acceptance "
                            "WHERE run = 'parent' ORDER BY task") == parent_rows,
                "selected execution changed the original run")
    print(f"{route}: retained the original attempt, fence and acceptance after {monotonic() - started:.2f}s")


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
