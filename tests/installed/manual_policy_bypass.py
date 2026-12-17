"""R32-W15: RetryPolicy, rerun and new backfills cannot bypass an installed hold.

One exact wheel, installed offline into a fresh environment, exercises two
installed holds. An ordinary SQLite task with a classified RetryPolicy loses
its body after an effect. Resume after the retry delay (CLI and SDK) and
every selected rerun that includes or expands through the held task are
refused or keep the original hold. Then the owner-operated UTC backfill
campaign holds an apply after its destination commit. Repeated and concurrent
applies return that hold. New, edited and aliased backfill campaigns over the
same target are refused without changing native admission or the destination.
Only the original destination receipt settles the held day.
"""

import argparse
import json
import sys
import tempfile
from pathlib import Path
from time import sleep

from daily_backfill_campaign import installed_journey
from local_preview import NO_VALUE, check_report, command, db_snapshot, require
from ordinary_retry import install_sqlite_venv

RETRY_DELAY_MS = 250

DAG = f"""\
import os
from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(name.encode() + b"\\n")
        effect.flush()
        os.fsync(effect.fileno())


@task
def seed():
    record("seed")
    return 1


@task(inputs={{"value": "seed"}}, retry={{"delay_ms": {RETRY_DELAY_MS}}})
def protected(value):
    record("protected")
    if Path("lose").exists():
        # Skip the result protocol after the effect: the outcome is unknown.
        os._exit(23)
    return value + 1


@task(inputs={{"value": "protected"}})
def downstream(value):
    record("downstream")
    return value
"""

SDK = """\
import json
import sys

from flow_sdk.local import LocalCommandError, LocalRunIncomplete, rerun, resume

operation, source, db, *rest = sys.argv[1:]
try:
    if operation == "resume":
        report = resume(source, db)
    elif rest[0] == "--dry-run":
        report = rerun(source, db, rest[1:], dry_run=True)
    else:
        report = rerun(source, db, rest[1:], rest[0])
except LocalRunIncomplete as incomplete:
    print(json.dumps(incomplete.report))
    sys.exit(1)
except LocalCommandError:
    sys.exit(2)
print(json.dumps(report))
"""


def check_ordinary_retry_and_rerun(root, flow, env):
    cwd = root / "ordinary"
    cwd.mkdir()
    source, db, sdk = cwd / "dag.py", cwd / "native.sqlite", cwd / "sdk.py"
    source.write_text(DAG, encoding="utf-8")
    sdk.write_text(SDK, encoding="utf-8")
    python = flow.with_name("python")
    (cwd / "lose").touch()

    def effects():
        return {path.stem: path.read_text().count("\n") for path in cwd.glob("*.effect")}

    expected = {
        "seed": ("succeeded", 1),
        "protected": ("held", NO_VALUE),
        "downstream": ("blocked", NO_VALUE),
    }
    run = [flow, "run", source, "--db", db]
    original = check_report(command("lose the protected body", run, cwd, env, code=2), expected)
    require(effects() == {"seed": 1, "protected": 1}, "loss fixture did not act exactly once")
    # Remove the fixture's loss trigger. An attempt that started again would now
    # succeed and record a second effect.
    (cwd / "lose").unlink()
    sleep(3 * RETRY_DELAY_MS / 1000)

    for label, argv in (
        ("CLI resume after the retry delay", [flow, "resume", source, "--db", db]),
        ("SDK resume after the retry delay", [python, "-I", sdk, "resume", source, db]),
    ):
        report = check_report(command(label, argv, cwd, env, code=1), expected)
        require(report == original, f"{label} changed the original hold")
    require(effects() == {"seed": 1, "protected": 1}, "RetryPolicy repeated the held body")
    require(
        check_report(command("inspect", [flow, "inspect", "--db", db], cwd, env), expected)
        == original,
        "inspection changed the original hold",
    )
    retained = db_snapshot(db, ignore_empty_wal=True)

    targets = iter(range(100))

    def target():
        return cwd / f"rerun-{next(targets)}.sqlite"

    for selection in (
        ["--task", "protected"],
        ["--task", "downstream"],
        ["--task", "protected", "--task", "downstream"],
        ["--task", "seed", "--include-downstream"],
        ["--task", "downstream", "--include-upstream"],
    ):
        for mode in (["--dry-run"], ["--db", target()]):
            stdout = command(
                f"rerun {selection} {mode[0]}",
                [flow, "rerun", source, "--from-db", db, *selection, *mode],
                cwd, env, code=2,
            )
            require(not stdout, f"held rerun {selection} returned a report")
    for tasks in (["protected"], ["downstream"]):
        for destination in ("--dry-run", target()):
            stdout = command(
                f"SDK rerun {tasks} {destination}",
                [python, "-I", sdk, "rerun", source, db, destination, *tasks],
                cwd, env, code=2,
            )
            require(not stdout, f"SDK held rerun {tasks} returned a report")
    require(not list(cwd.glob("rerun-*.sqlite")), "a refused rerun created a target store")
    require(db_snapshot(db, ignore_empty_wal=True) == retained, "a refusal changed the parent store")
    require(effects() == {"seed": 1, "protected": 1}, "a refused rerun executed a task body")

    # The unaffected predecessor remains selectable on its own.
    seeded = cwd / "seed-rerun.sqlite"
    report = json.loads(command(
        "rerun the unaffected predecessor",
        [flow, "rerun", source, "--from-db", db, "--task", "seed", "--db", seeded],
        cwd, env,
    ))
    require(report["rerun"]["selected"] == ["seed"]
            and report["tasks"]["seed"]["status"] == "succeeded",
            "unaffected work could not rerun")
    require(db_snapshot(db, ignore_empty_wal=True) == retained, "unrelated rerun changed the hold")
    require(effects() == {"seed": 2, "protected": 1}, "unrelated rerun touched the held task")
    print("ordinary hold: retry delay, CLI/SDK resume and held reruns refused; unrelated rerun ran")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="rf-manual-policy-") as directory:
        root = Path(directory)
        flow, env = install_sqlite_venv(root, wheel)
        check_ordinary_retry_and_rerun(root, flow, env)
        campaign = root / "campaign-root"
        campaign.mkdir(mode=0o700)
        installed_journey(flow, env, campaign, 5, held_bypass=True)
    print("R32-W15 installed manual-policy bypass journey passed", file=sys.stderr)


if __name__ == "__main__":
    main()
