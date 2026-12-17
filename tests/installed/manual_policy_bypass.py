"""R32-W15, P29 and P30: declared once-only scopes cannot be bypassed.

One exact wheel, installed offline into a fresh environment, exercises the
public once-only (manual recovery) policy on an ordinary SQLite DAG. The
held task declares ``once={"asset": ..., "partition": ...}`` and a
``retry`` policy. After its body acts and its worker is lost, that one
durable hold is inspectable through ``flow recovery``. Resume after the retry
delay (CLI, SDK and concurrent processes), every selected rerun that includes
or expands through a once task, a new run on the same database and edited or
removed declarations are refused or return the original hold, without another
effect. A classified RetryTask failure of a once scope is terminal, not
retried. Independent scopes and unrelated reruns still run. Releasing
exclusion records an audit without authorizing a repeat. Unless
``--once-only`` is given, the owner-operated UTC backfill campaign then shows
that new backfills of a held campaign target are refused (a separate hold).
"""

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from time import sleep

from daily_backfill_campaign import installed_journey
from local_preview import NO_VALUE, check_report, command, db_snapshot, require
from ordinary_retry import install_sqlite_venv

RETRY_DELAY_MS = 250
DAY = {"asset": "warehouse:orders", "partition": "2026-11-29"}
OTHER_DAY = {"asset": "warehouse:orders", "partition": "2026-11-30"}

DAG = f"""\
import os
from pathlib import Path

from flow_sdk.local import RetryTask, task


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(name.encode() + b"\\n")
        effect.flush()
        os.fsync(effect.fileno())


@task
def seed():
    record("seed")
    return 1


@task(inputs={{"value": "seed"}}, retry={{"delay_ms": {RETRY_DELAY_MS}}}, once={DAY!r})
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


@task(once={OTHER_DAY!r})
def other_day():
    record("other_day")
    return 2
"""

FLAKY = f"""\
from pathlib import Path

from flow_sdk.local import RetryTask, task


@task(retry={{"delay_ms": {RETRY_DELAY_MS}}}, once={{"asset": "warehouse:audit"}})
def flaky():
    with Path("flaky.effect").open("ab") as effect:
        effect.write(b"flaky\\n")
    raise RetryTask("classified transient failure")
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
except ValueError:
    sys.exit(3)
print(json.dumps(report))
"""


def recovery(flow, cwd, env, *args, code=0):
    stdout = command(f"recovery {args[0]}", [flow, "recovery", *args, "--json"], cwd, env, code=code)
    envelope = json.loads(stdout)
    require(envelope["operation"] == "recovery", "unexpected recovery envelope")
    return envelope


def check_once_policy(root, flow, env):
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
        "other_day": ("succeeded", 2),
    }
    run = [flow, "run", source, "--db", db]
    original = check_report(command("lose the once body", run, cwd, env, code=2), expected)
    require(
        effects() == {"seed": 1, "protected": 1, "other_day": 1},
        "loss fixture did not act exactly once; the independent scope did not run",
    )
    # Remove the fixture's loss trigger. An attempt that started again would
    # now succeed and record a second effect.
    (cwd / "lose").unlink()
    sleep(3 * RETRY_DELAY_MS / 1000)

    # P29: the original admission and its hold are durable and inspectable.
    revision = json.loads(command(
        "dry-run revision", [flow, "rerun", source, "--from-db", db, "--task", "seed", "--dry-run"],
        cwd, env,
    ))["rerun"]["parent_revision"]
    held = recovery(flow, cwd, env, "hold", db, "local-preview-v1", revision, "protected")["data"]
    require(held["found"], "once hold is not inspectable")
    summary = held["record"]["summary"]
    require(
        summary["epoch"] == 1
        and summary["reason"] == {"kind": "prior_dispatch_unresolved"}
        and held["record"]["scopes"] == [{"kind": "asset", **DAY}],
        f"unexpected once hold: {held}",
    )
    listed = recovery(flow, cwd, env, "list", db, "--limit", "10")["data"]["holds"]
    require(
        [hold["invocation"]["task"] for hold in listed] == ["protected"]
        and listed[0]["attempt"] == summary["attempt"]
        and listed[0]["generation"] == summary["generation"],
        f"once hold is not listed: {listed}",
    )
    released = recovery(flow, cwd, env, "hold", db, "local-preview-v1", revision, "other_day")
    require(not released["data"]["found"], "a completed once scope reported a hold")

    for label, argv in (
        ("CLI resume after the retry delay", [flow, "resume", source, "--db", db]),
        ("SDK resume after the retry delay", [python, "-I", sdk, "resume", source, db]),
    ):
        report = check_report(command(label, argv, cwd, env, code=1), expected)
        require(report == original, f"{label} changed the original hold")
    # Concurrent resumes from fresh processes cannot race a second dispatch.
    racers = [
        subprocess.Popen([flow, "resume", source, "--db", db], cwd=cwd, env=env,
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        for _ in range(3)
    ]
    for racer in racers:
        stdout, _ = racer.communicate(timeout=120)
        require(racer.returncode == 1, "concurrent resume did not return the hold")
        require(check_report(stdout.decode(), expected) == original, "concurrent resume changed the hold")
    require(
        effects() == {"seed": 1, "protected": 1, "other_day": 1},
        "RetryPolicy, resume or a race repeated a once scope",
    )
    retained = db_snapshot(db, ignore_empty_wal=True)

    # P30: a new run on the held store, and edited or removed declarations, are refused.
    command("new run on the held store", run, cwd, env, code=2)
    for label, text in (
        ("edited once partition", DAG.replace(DAY["partition"], "2026-12-01")),
        ("removed once declaration", DAG.replace(f", once={DAY!r}", "")),
        ("removed retry policy", DAG.replace(f', retry={{"delay_ms": {RETRY_DELAY_MS}}}', "")),
    ):
        edited = cwd / "edited.py"
        edited.write_text(text, encoding="utf-8")
        require(edited.read_text() != DAG, f"{label}: fixture edit did not apply")
        command(label, [flow, "resume", edited, "--db", db], cwd, env, code=2)
        edited.unlink()
    require(db_snapshot(db, ignore_empty_wal=True) == retained, "a refusal changed the store")

    targets = iter(range(100))

    def target():
        return cwd / f"rerun-{next(targets)}.sqlite"

    for selection in (
        ["--task", "protected"],
        ["--task", "downstream"],
        ["--task", "other_day"],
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
            require(not stdout, f"once rerun {selection} returned a report")
    for tasks in (["protected"], ["downstream"], ["other_day"]):
        for destination in ("--dry-run", target()):
            stdout = command(
                f"SDK rerun {tasks} {destination}",
                [python, "-I", sdk, "rerun", source, db, destination, *tasks],
                cwd, env, code=2,
            )
            require(not stdout, f"SDK once rerun {tasks} returned a report")
    require(not list(cwd.glob("rerun-*.sqlite")), "a refused rerun created a target store")
    require(db_snapshot(db, ignore_empty_wal=True) == retained, "a refusal changed the parent store")
    require(
        effects() == {"seed": 1, "protected": 1, "other_day": 1},
        "a refused rerun executed a task body",
    )

    # Unaffected work remains selectable on its own.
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
    require(effects() == {"seed": 2, "protected": 1, "other_day": 1},
            "unrelated rerun touched a once scope")

    # Deliberate exclusion-only release is audited and authorizes no repeat.
    authority = recovery(flow, cwd, env, "authority", db)["data"]
    # The ordinary route submits no replacement invocation, so the public
    # deliberate-repeat route refuses before any record or dispatch.
    for replacement in ("other_day", "protected-replacement"):
        refused = recovery(
            flow, cwd, env, "repeat-once", db, authority["namespace"], authority["incarnation"],
            "local-preview-v1", revision, "protected", summary["attempt"], summary["generation"],
            "local-preview-v1", revision, replacement, "operator:w20", "accept-duplicate",
            "possible_overlap_and_duplicate_effects", code=2,
        )
        require(refused["error"]["code"] == "DELIBERATE_REPEAT_DENIED",
                f"ordinary once repeat was not denied: {refused}")
    no_repeat = recovery(flow, cwd, env, "once-recovery", db, "local-preview-v1", revision, "protected")
    require(not no_repeat["data"]["found"], "a refused repeat left a decision")
    require(recovery(flow, cwd, env, "hold", db, "local-preview-v1", revision, "protected")["data"] == held,
            "a refused repeat changed the hold")
    record = recovery(
        flow, cwd, env, "release-without-repeat", db, authority["namespace"],
        authority["incarnation"], "local-preview-v1", revision, "protected",
        summary["attempt"], summary["generation"], "operator:w15", "effects-unassessed",
    )["data"]
    require(record["action"] == "release_without_repeat"
            and record["original"]["summary"]["attempt"] == summary["attempt"],
            "release did not record the original hold")
    report = check_report(
        command("resume after release", [flow, "resume", source, "--db", db], cwd, env, code=1),
        expected,
    )
    require(report == original, "release changed the reported hold")
    require(effects() == {"seed": 2, "protected": 1, "other_day": 1},
            "release authorized a repeat of the once scope")
    history = recovery(flow, cwd, env, "exclusion-release", db, "local-preview-v1", revision, "protected")
    require(history["data"]["found"], "release history is not retained")
    no_repeat = recovery(flow, cwd, env, "once-recovery", db, "local-preview-v1", revision, "protected")
    require(not no_repeat["data"]["found"], "release recorded a repeat decision")

    # A classified failure under RetryPolicy is terminal for a once scope.
    flaky, flaky_db = cwd / "flaky.py", cwd / "flaky.sqlite"
    flaky.write_text(FLAKY, encoding="utf-8")
    check_report(
        command("classified once failure", [flow, "run", flaky, "--db", flaky_db], cwd, env, code=1),
        {"flaky": ("failed", NO_VALUE)},
    )
    sleep(3 * RETRY_DELAY_MS / 1000)
    check_report(
        command("resume classified once failure", [flow, "resume", flaky, "--db", flaky_db],
                cwd, env, code=1),
        {"flaky": ("failed", NO_VALUE)},
    )
    require(effects()["flaky"] == 1, "RetryPolicy repeated a once scope after a known failure")
    print("once policy: lost scope held once; retry, resume, race, rerun, new run and edits refused;"
          " independent scope and unrelated rerun ran; deliberate repeat refused;"
          " release authorized no repeat")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--once-only", action="store_true",
                        help="run only the ordinary once-only policy journey (P29/P30)")
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="rf-manual-policy-") as directory:
        root = Path(directory)
        flow, env = install_sqlite_venv(root, wheel)
        check_once_policy(root, flow, env)
        if not args.once_only:
            campaign = root / "campaign-root"
            campaign.mkdir(mode=0o700)
            installed_journey(flow, env, campaign, 5, held_bypass=True)
    print("R32-W15 installed manual-policy bypass journey passed", file=sys.stderr)


if __name__ == "__main__":
    main()
