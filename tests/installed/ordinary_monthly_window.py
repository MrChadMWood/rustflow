"""Check and run a monthly window with stock SQLite, then read its exact inputs."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
import time

from local_preview import ROOT, require
from ordinary_retry import install_sqlite_venv
from ordinary_resume import wait_for


SOURCE = """\
from pathlib import Path
from flow_sdk.local import task

@task
def first_day():
    return False

@task
def second_day():
    if Path("fail-second").exists():
        raise RuntimeError("fixture missing output")
    return None

@task(inputs={"first": "first_day", "second": "second_day"})
def total(first, second):
    assert first is False and second is None
    Path("ran-total").touch()
    return 7
"""

MIXED_SOURCE = """\
from pathlib import Path
from flow_sdk.local import task

@task
def a_month():
    return False

@task
def b_exact():
    if Path("fail-exact").exists():
        raise RuntimeError("no successful exact input")
    return None

@task(inputs={"month": "a_month", "reference": "b_exact"})
def consume(month, reference):
    assert month is False and reference is None
    Path("ran-mixed").touch()
    return 7
"""

UNPARTITIONED_SOURCE = """\
from pathlib import Path
from flow_sdk.local import task

@task
def first_hour():
    return False

@task
def second_hour():
    return 15

@task
def side():
    if Path("fail-side").exists():
        raise RuntimeError("no successful unpartitioned input")
    return None

@task(inputs={"first": "first_hour", "second": "second_hour", "reference": "side"})
def total(first, second, reference):
    assert first is False and second == 15 and reference is None
    Path("ran-with-side").touch()
    return 7
"""


def exercise(root, flow, environment, *, mixed_output=False, two_day_output=False, registered=None):
    profile = root / "window.json"
    source = root / "ordinary.py"
    source.write_text(SOURCE, encoding="utf-8")
    calendar = (ROOT / "tests/fixtures/calendar/monthly/America_New_York.tzif").read_bytes()
    declaration = {
        "version": 1, "consumer": "total", "tzif_hex": calendar.hex(),
        "horizon_start_utc": 1672531200, "horizon_end_utc": 1735689600,
        "anchor_local_seconds": 1709251200, "preceding_months": 1,
        "members": [
            {"utc_seconds": 1709182800, "producer": "first_day", "input": "first"},
            {"utc_seconds": 1710046800, "producer": "second_day", "input": "second"},
            {"utc_seconds": 1711944000, "producer": "next_month", "input": "outside"},
        ],
    }

    def write(value):
        profile.write_text(json.dumps(value), encoding="utf-8")
        profile.chmod(0o600)

    def call(*args, status=0):
        result = subprocess.run(
            [str(flow), *map(str, args)], cwd=root, env=environment,
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20, check=False,
        )
        if status is None:
            require(result.returncode != 0, f"unexpected success for {args}")
        else:
            require(result.returncode == status, f"{args}: {result.stdout}{result.stderr}")
        return result

    def bind():
        response = call("mapped", "bind-window", profile, source).stdout
        report = json.loads(response)
        route = f"v{report['version']}" if "requested_coverage" in report else "scalar"
        print(f"{route} bind sha256:", sha256(response.encode()).hexdigest(), flush=True)
        return report

    write(declaration | {
        "anchor_local_seconds": 1730419200, "preceding_months": 0,
        "members": [
            {"utc_seconds": 1730611800, "producer": "first_day", "input": "first"},
            {"utc_seconds": 1730615400, "producer": "second_day", "input": "second"},
        ],
    })
    fold = bind()
    require(len(fold["utc_intervals"]) == 2, fold)
    require([row["utc_seconds"] for row in fold["required_inputs"]] == [1730611800, 1730615400], fold)

    write(declaration)
    binding = bind()
    require(not binding["execution_authorized"], binding)
    require(binding["window_start_local"] == 1706745600, binding)
    require(binding["window_end_local"] == 1711929600, binding)
    require(binding["utc_intervals"] == [
        {"start_utc": 1706763600, "end_utc": 1710054000, "offset_seconds": -18000},
        {"start_utc": 1710054000, "end_utc": 1711944000, "offset_seconds": -14400},
    ], binding)
    require([row["input"] for row in binding["required_inputs"]] == ["first", "second"], binding)
    pin = binding["window_pin"]
    revision = binding["plan_revision"]
    pins = ["--window-pin", pin, "--plan-revision", revision]

    def run(db, status=0):
        return call("mapped", "run-window", profile, source, "--db", db, *pins, status=status)

    invalid = root / "must-not-create.sqlite"
    source.write_text(SOURCE.replace(
        '@task(inputs={"first": "first_day", "second": "second_day"})\ndef total(first, second):',
        '@task(inputs={"first": "first_day"})\ndef total(first):',
    ), encoding="utf-8")
    result = run(invalid, status=None)
    require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in result.stderr, result.stderr)
    require(not invalid.exists(), "incomplete graph reached native submission")
    source.write_text(SOURCE, encoding="utf-8")
    success = root / "success.sqlite"
    failure = root / "failure.sqlite"
    changed = [declaration["members"][0] | {"utc_seconds": 1709096400}, *declaration["members"][1:]]
    alternate = declaration | {"members": changed}
    write(alternate)
    alternate_binding = bind()
    require(alternate_binding["graph_revision"] == binding["graph_revision"], alternate_binding)
    require(alternate_binding["window_pin"] != pin, alternate_binding)
    require(alternate_binding["plan_revision"] != revision, alternate_binding)
    require(
        [(row["input"], row["producer"]) for row in alternate_binding["required_inputs"]]
        == [(row["input"], row["producer"]) for row in binding["required_inputs"]],
        alternate_binding,
    )
    write(declaration)

    def state(db):
        with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
            incarnation, = conn.execute("SELECT incarnation FROM deployment").fetchone()
            accepted = conn.execute("SELECT task, commit_id, succeeded FROM accepted ORDER BY task").fetchall()
            return incarnation, accepted

    def attempts(db):
        with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
            return conn.execute(
                "SELECT task, id, revision, epoch, state FROM attempt ORDER BY task, epoch"
            ).fetchall()

    def inspect(db, incarnation, status=0, expected=binding):
        extra = ["--exact-input-pin", expected["exact_input_pin"]] if "exact_input_pin" in expected else []
        return call("mapped", "inspect-window", profile, "--db", db,
                    "--window-pin", expected["window_pin"],
                    "--graph-revision", expected["graph_revision"],
                    "--incarnation", incarnation, *extra, status=status)

    def resume(db, *args, status=0, expected=binding):
        return call("mapped", "resume-window", profile, source, "--db", db,
                    "--window-pin", expected["window_pin"],
                    "--plan-revision", expected["plan_revision"], *args, status=status)

    call("mapped", "run-window", profile, source, "--db", success, *pins, "--max-attempts", 1, status=1)
    incarnation, receipts = state(success)
    initial_attempts = attempts(success)
    require([row[0] for row in initial_attempts] == ["first_day"], initial_attempts)
    stopped = json.loads(inspect(success, incarnation).stdout)
    original = stopped["output_evidence"]["first"]
    require(receipts == [("first_day", original["commit"], 1)], receipts)
    require(stopped["required_inputs"] == binding["required_inputs"], stopped)
    require(stopped["output_evidence"] == {"first": original, "second": None}, stopped)
    require(not (root / "ran-total").exists(), "consumer ran with a missing input")
    run(success, status=None)
    write(alternate)
    wrong = resume(success, status=None, expected=alternate_binding)
    require("resume plan does not match the retained ordinary DAG" in wrong.stderr, wrong.stderr)
    require(state(success) == (incarnation, receipts) and attempts(success) == initial_attempts,
            "refused resume changed the original run or claimed a task")
    write(declaration)
    resume(success, "--max-attempts", 1, status=1)
    partial = json.loads(inspect(success, incarnation).stdout)
    require(partial["output_evidence"]["first"] == original, partial)
    require(partial["output_evidence"]["second"]["fence"]["invocation"]["revision"] == revision, partial)
    require([row[0] for row in attempts(success)] == ["first_day", "second_day"], attempts(success))
    require(not (root / "ran-total").exists(), "bounded resume ran more than one attempt")
    resume(success)
    finished = attempts(success)
    require([row[0] for row in finished] == ["first_day", "second_day", "total"], finished)
    require(finished[:1] == initial_attempts, finished)
    require(state(success)[0] == incarnation, "resume replaced the original deployment")
    require(json.loads(inspect(success, incarnation).stdout)["output_evidence"] == partial["output_evidence"],
            "resume replaced accepted producer receipts")
    resume(success)
    require(attempts(success) == finished, "resume reran accepted work")
    (root / "ran-total").unlink()
    plain = root / "plain.sqlite"
    call("run", source, "--db", plain)
    (root / "ran-total").unlink()
    (root / "fail-second").touch()
    run(failure, status=1)
    failed_attempts = attempts(failure)
    resume(failure, status=1)
    require(attempts(failure) == failed_attempts, "resume retried a terminal producer failure")
    require(not (root / "ran-total").exists(), "missing member reached the consumer")
    source.rename(root / "offline")

    # The plain run is an execution-engine deployment (no old receipts).
    with sqlite3.connect(plain.as_uri() + "?mode=ro", uri=True) as conn:
        plain_incarnation, = conn.execute("SELECT incarnation FROM deployment").fetchone()
    refused = inspect(plain, plain_incarnation, status=None).stderr
    # The window inspector cannot read an engine deployment and refuses it
    # without confirming a read; it never accepts the plain run as a window.
    require("ORDINARY_MONTHLY_WINDOW_READ_UNCONFIRMED" in refused,
            f"ordinary run without a window was accepted: {refused}")

    for db in (success, failure):
        before = state(db)
        incarnation, receipts = before
        report = inspect(db, incarnation).stdout
        mapped = json.loads(report)
        require(mapped["mapping_relation_revision"] == binding["mapping_relation_revision"], mapped)
        require(mapped["required_inputs"] == binding["required_inputs"], mapped)
        require(not mapped["execution_authorized"], mapped)
        evidence = mapped["output_evidence"]
        commits = {task: commit for task, commit, succeeded in receipts if succeeded}
        for input_name, task in (("first", "first_day"), ("second", "second_day")):
            actual = evidence[input_name]
            if task in commits:
                require(actual["commit"] == commits[task], mapped)
                require(actual["fence"]["invocation"]["revision"] == revision, mapped)
            else:
                require(db == failure and input_name == "second" and actual is None, mapped)
        require(("total" in commits) == (db == success), receipts)
        require(inspect(db, incarnation).stdout == report and state(db) == before, "read changed native state")
        require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in inspect(db, "other", status=None).stderr,
                "wrong incarnation was accepted")
        wrong = inspect(db, incarnation, status=None, expected=binding | {"graph_revision": "sha256:" + "0" * 64})
        require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr, "wrong graph revision was accepted")
        write(alternate)
        require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in inspect(db, incarnation, status=None).stderr,
                "changed membership reused the old pin")
        require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in inspect(
            db, incarnation, status=None, expected=alternate_binding,
        ).stderr, "new valid pin with identical DATA edges was accepted for the original run")
        write(declaration)

    source.write_text("from flow_sdk.local import task\n@task\ndef total():\n    return False\n", encoding="utf-8")
    write(declaration | {"members": []})
    empty_binding = bind()
    require(empty_binding["required_inputs"] == [], empty_binding)
    db = root / "empty.sqlite"
    empty_pins = ["--window-pin", empty_binding["window_pin"], "--plan-revision", empty_binding["plan_revision"]]
    call("mapped", "run-window", profile, source, "--db", db, *empty_pins)
    source.rename(root / "offline-empty")
    result = inspect(db, state(db)[0], expected=empty_binding)
    require(json.loads(result.stdout)["output_evidence"] == {}, result.stdout)

    members = [
        {"utc_seconds": 1704085200 + 86400 * day, "producer": f"day_{day}", "input": f"input_{day}"}
        for day in range(63)
    ]
    inputs = {row["input"]: row["producer"] for row in members}
    producers = "\n".join(f"@task\ndef {producer}():\n    return 1\n" for producer in inputs.values())
    source.write_text(
        "from flow_sdk.local import task\n\n" + producers
        + f"\n@task(inputs={inputs!r})\ndef total({', '.join(inputs)}):\n"
        + f"    assert sum(({', '.join(inputs)})) == {len(inputs)}\n    return True\n",
        encoding="utf-8",
    )
    wide = declaration | {"preceding_months": 2, "members": members}
    write(wide | {"preceding_months": 100})
    result = call("mapped", "bind-window", profile, source, status=None)
    require("CALENDAR_HORIZON_UNPROVEN" in result.stderr, result.stderr)
    write(wide | {"members": [*members, {
        "utc_seconds": members[-1]["utc_seconds"] + 86400, "producer": "overflow", "input": "overflow",
    }]})
    result = call("mapped", "bind-window", profile, source, status=None)
    require("INVALID_ORDINARY_MONTHLY_WINDOW" in result.stderr, result.stderr)
    write(wide)
    wide_binding = bind()
    require(wide_binding["window_start_local"] == 1704067200, wide_binding)
    require(len(wide_binding["required_inputs"]) == len(members), wide_binding)
    db = root / "wide.sqlite"
    call("mapped", "run-window", profile, source, "--db", db,
         "--window-pin", wide_binding["window_pin"], "--plan-revision", wide_binding["plan_revision"])
    source.rename(root / "offline-wide")
    result = json.loads(inspect(db, state(db)[0], expected=wide_binding).stdout)
    require(result["output_evidence"].keys() == inputs.keys(), result)
    require(all(result["output_evidence"].values()), result)

    source.write_text(MIXED_SOURCE, encoding="utf-8")
    monthly_member = {"utc_seconds": 1709182800, "producer": "a_month", "input": "month"}
    exact_input = {
        "input": "reference", "producer": "b_exact",
        "source_partition": "baseline-2023", "target_partition": "comparison",
    }
    mixed_profile = declaration | {
        "consumer": "consume", "members": [monthly_member], "exact_input": exact_input,
    }
    write(mixed_profile)
    mixed_binding = bind()
    require([row["input"] for row in mixed_binding["required_inputs"]] == ["month", "reference"], mixed_binding)
    require(mixed_binding["exact_input"]["binding"] == exact_input, mixed_binding)
    require(mixed_binding["mapping_relation_revision"] !=
            mixed_binding["exact_input"]["mapping_relation_revision"], mixed_binding)

    changed_exact = mixed_profile | {"exact_input": exact_input | {"source_partition": "baseline-2022"}}
    changed_window = mixed_profile | {"members": [monthly_member | {"utc_seconds": 1709096400}]}
    write(changed_exact)
    exact_alternate = bind()
    require(exact_alternate["window_pin"] == mixed_binding["window_pin"], exact_alternate)
    require(exact_alternate["exact_input_pin"] != mixed_binding["exact_input_pin"], exact_alternate)
    write(changed_window)
    window_alternate = bind()
    require(window_alternate["window_pin"] != mixed_binding["window_pin"], window_alternate)
    require(window_alternate["exact_input_pin"] == mixed_binding["exact_input_pin"], window_alternate)
    for alternate in (exact_alternate, window_alternate):
        require(alternate["graph_revision"] == mixed_binding["graph_revision"], alternate)
        require(alternate["plan_revision"] != mixed_binding["plan_revision"], alternate)
        require(
            [(row["input"], row["producer"]) for row in alternate["required_inputs"]]
            == [("month", "a_month"), ("reference", "b_exact")], alternate,
        )
    write(mixed_profile)

    def mixed_run(verb, db, *args, status=0, expected=mixed_binding):
        extra = ["--exact-input-pin", expected["exact_input_pin"]] if "exact_input_pin" in expected else []
        return call("mapped", verb, profile, source, "--db", db, "--window-pin", expected["window_pin"],
                    "--plan-revision", expected["plan_revision"], *extra, *args, status=status)

    invalid = root / "missing-binding.sqlite"
    source.write_text(MIXED_SOURCE.replace(
        '@task(inputs={"month": "a_month", "reference": "b_exact"})\ndef consume(month, reference):',
        '@task(inputs={"month": "a_month"})\ndef consume(month):',
    ), encoding="utf-8")
    wrong = mixed_run("run-window", invalid, status=None)
    require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr and not invalid.exists(), wrong.stderr)
    source.write_text(MIXED_SOURCE, encoding="utf-8")
    missing_pin = {key: value for key, value in mixed_binding.items() if key != "exact_input_pin"}
    wrong = mixed_run("run-window", invalid, status=None, expected=missing_pin)
    require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr and not invalid.exists(), wrong.stderr)

    db = root / "mixed.sqlite"
    mixed_run("run-window", db, "--max-attempts", 1, status=1)
    incarnation, accepted = state(db)
    initial_attempts = attempts(db)
    stopped = json.loads(inspect(db, incarnation, expected=mixed_binding).stdout)
    month_receipt = stopped["output_evidence"]["month"]
    require(accepted == [("a_month", month_receipt["commit"], 1)], stopped)
    require(stopped["output_evidence"]["reference"] is None and not (root / "ran-mixed").exists(), stopped)
    for profile_revision, alternate in ((changed_exact, exact_alternate), (changed_window, window_alternate)):
        write(profile_revision)
        wrong = mixed_run("resume-window", db, status=None, expected=alternate)
        require("resume plan does not match the retained ordinary DAG" in wrong.stderr, wrong.stderr)
        require(state(db) == (incarnation, accepted) and attempts(db) == initial_attempts,
                "a newly valid pin reached a claim")
    write(mixed_profile)
    for field, alternate in (("window_pin", window_alternate), ("exact_input_pin", exact_alternate)):
        crossed = mixed_binding | {field: alternate[field]}
        wrong = mixed_run("resume-window", db, status=None, expected=crossed)
        require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr, wrong.stderr)
        require(state(db) == (incarnation, accepted) and attempts(db) == initial_attempts,
                "crossed pins reached a claim")

    mixed_run("resume-window", db, "--max-attempts", 1, status=1)
    partial = json.loads(inspect(db, incarnation, expected=mixed_binding).stdout)["output_evidence"]
    require(partial["month"] == month_receipt and partial["reference"], partial)
    require(state(db) == (incarnation, [
        ("a_month", partial["month"]["commit"], 1),
        ("b_exact", partial["reference"]["commit"], 1),
    ]), partial)
    require(partial["reference"]["fence"]["invocation"]["task"] == "b_exact", partial)
    require([row[0] for row in attempts(db)] == ["a_month", "b_exact"], attempts(db))
    mixed_run("resume-window", db)
    completed = attempts(db)
    require([row[0] for row in completed] == ["a_month", "b_exact", "consume"], completed)
    require(completed[:1] == initial_attempts, completed)
    require(all(row[2] == mixed_binding["plan_revision"] for row in completed), completed)
    (root / "ran-mixed").unlink()
    (root / "fail-exact").touch()
    failure = root / "mixed-failure.sqlite"
    mixed_run("run-window", failure, status=1)
    failed_attempts = attempts(failure)
    failed_incarnation = state(failure)[0]
    failed_before = inspect(failure, failed_incarnation, expected=mixed_binding).stdout
    mixed_run("resume-window", failure, status=1)
    require(failed_attempts == attempts(failure) and not (root / "ran-mixed").exists(), failed_attempts)
    source.rename(root / "offline-mixed")
    reopened = json.loads(inspect(db, incarnation, expected=mixed_binding).stdout)
    require(reopened["output_evidence"] == partial, reopened)
    require(reopened["exact_input"] == mixed_binding["exact_input"], reopened)
    require(not reopened["execution_authorized"], reopened)
    failed_report = inspect(failure, failed_incarnation, expected=mixed_binding).stdout
    require(failed_report == failed_before, "blocked resume changed stopped input evidence")
    failed = json.loads(failed_report)
    require(failed["required_inputs"] == reopened["required_inputs"], failed)
    require(failed["output_evidence"]["month"] and failed["output_evidence"]["reference"] is None, failed)
    wrong = inspect(db, incarnation, status=None, expected=missing_pin)
    require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr, wrong.stderr)
    for profile_revision, alternate in ((changed_exact, exact_alternate), (changed_window, window_alternate)):
        write(profile_revision)
        wrong = inspect(db, incarnation, status=None, expected=alternate)
        require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr, wrong.stderr)

    source.write_text(UNPARTITIONED_SOURCE, encoding="utf-8")
    side = {"kind": "unpartitioned", "input": "reference", "producer": "side"}
    fold_members = [
        {"utc_seconds": 1730611800, "producer": "first_hour", "input": "first"},
        {"utc_seconds": 1730615400, "producer": "second_hour", "input": "second"},
    ]
    side_profile = declaration | {
        "anchor_local_seconds": 1730419200, "preceding_months": 0,
        "members": fold_members, "exact_input": side,
    }
    write(side_profile)
    side_binding = bind()
    require(len(side_binding["utc_intervals"]) == 2, side_binding)
    window_inputs = side_binding["required_inputs"][:-1]
    require(
        [(row["utc_seconds"], row["producer"], row["input"]) for row in window_inputs]
        == [(row["utc_seconds"], row["producer"], row["input"]) for row in fold_members],
        side_binding,
    )
    require(side_binding["required_inputs"][-1] == side, side_binding)
    require(side_binding["exact_input"] == {"binding": side}, side_binding)

    mapped_profile = side_profile | {
        "exact_input": {
            "input": "reference", "producer": "side",
            "source_partition": "baseline", "target_partition": "comparison",
        },
    }
    write(mapped_profile)
    mapped = bind()
    for field in ("window_pin", "graph_revision"):
        require(mapped[field] == side_binding[field], mapped)
    for field in ("exact_input_pin", "plan_revision"):
        require(mapped[field] != side_binding[field], mapped)
    for invalid_exact in (
        side | {"source_partition": "baseline", "target_partition": "comparison"},
        {"input": "reference", "producer": "side"},
    ):
        write(side_profile | {"exact_input": invalid_exact})
        call("mapped", "bind-window", profile, source, status=None)
    outside = {"utc_seconds": 1733029200, "producer": "side", "input": "outside"}
    write(side_profile | {"members": [*fold_members, outside]})
    wrong = call("mapped", "bind-window", profile, source, status=None)
    require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr, wrong.stderr)

    write(side_profile)
    db = root / "with-side.sqlite"
    crossed = side_binding | {"exact_input_pin": mapped["exact_input_pin"]}
    wrong = mixed_run("run-window", db, status=None, expected=crossed)
    require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr and not db.exists(), wrong.stderr)
    mixed_run("run-window", db, "--max-attempts", 1, status=1, expected=side_binding)
    incarnation, accepted = state(db)
    initial_attempts = attempts(db)
    evidence = json.loads(inspect(db, incarnation, expected=side_binding).stdout)["output_evidence"]
    first_receipt = evidence["first"]
    require(accepted == [("first_hour", first_receipt["commit"], 1)], accepted)
    require(evidence == {"first": first_receipt, "second": None, "reference": None}, evidence)

    wrong = mixed_run("resume-window", db, status=None, expected=crossed)
    require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr, wrong.stderr)
    write(mapped_profile)
    wrong = mixed_run("resume-window", db, status=None, expected=mapped)
    require("resume plan does not match the retained ordinary DAG" in wrong.stderr, wrong.stderr)
    require(state(db) == (incarnation, accepted) and attempts(db) == initial_attempts, wrong.stderr)
    write(side_profile)
    mixed_run("resume-window", db, expected=side_binding)
    completed = attempts(db)
    require([row[0] for row in completed] == ["first_hour", "second_hour", "side", "total"], completed)
    require(completed[:1] == initial_attempts and (root / "ran-with-side").exists(), completed)

    (root / "ran-with-side").unlink()
    (root / "fail-side").touch()
    failed_db = root / "failed-side.sqlite"
    mixed_run("run-window", failed_db, status=1, expected=side_binding)
    failed_attempts = attempts(failed_db)
    mixed_run("resume-window", failed_db, status=1, expected=side_binding)
    require([row[0] for row in failed_attempts] == ["first_hour", "second_hour", "side"], failed_attempts)
    require(attempts(failed_db) == failed_attempts and not (root / "ran-with-side").exists(), failed_attempts)

    source.rename(root / "offline-side")
    reopened = json.loads(inspect(db, incarnation, expected=side_binding).stdout)
    require(reopened["exact_input"] == {"binding": side} and not reopened["execution_authorized"], reopened)
    require(reopened["output_evidence"]["first"] == first_receipt, reopened)
    receipts = reopened["output_evidence"]
    require(
        {name: receipt["fence"]["invocation"]["task"] for name, receipt in receipts.items()}
        == {"first": "first_hour", "second": "second_hour", "reference": "side"},
        receipts,
    )
    require(
        {receipt["fence"]["invocation"]["task"]: receipt["commit"] for receipt in receipts.values()}
        == {task: commit for task, commit, succeeded in state(db)[1] if task != "total" and succeeded},
        receipts,
    )
    wrong = inspect(db, incarnation, status=None, expected=crossed)
    require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr, wrong.stderr)
    failed = json.loads(inspect(failed_db, state(failed_db)[0], expected=side_binding).stdout)
    failed_evidence = failed["output_evidence"]
    require(failed_evidence["first"] and failed_evidence["second"] and failed_evidence["reference"] is None, failed)

    # A successful scalar consumer is not an asset publication. Neither the
    # asset declaration alone nor the owner selection alone grants authority.
    source.write_text(UNPARTITIONED_SOURCE, encoding="utf-8")
    proposed_output = {
        "asset": "daily:total",
        "day_start_local_seconds": 1730592000,  # Nov 3, 2024 in the pinned calendar
    }
    publication_profile = side_profile | {"selected_publication": proposed_output}
    absent = root / "must-not-publish.sqlite"
    saved = state(db), attempts(db)
    write(publication_profile)
    for operation in (
        lambda: call("mapped", "bind-window", profile, source, status=None),
        lambda: mixed_run("run-window", absent, status=None, expected=side_binding),
        lambda: mixed_run("resume-window", db, status=None, expected=side_binding),
        lambda: inspect(db, incarnation, status=None, expected=side_binding),
    ):
        refused = operation()
        require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in refused.stderr and not refused.stdout, refused)
    require(not absent.exists() and (state(db), attempts(db)) == saved, "refusal changed native state")

    write(side_profile)
    publication_source = UNPARTITIONED_SOURCE.replace(
        '"reference": "side"})', '"reference": "side"}, assets=["daily:total"])',
    ).replace('return 7', 'return b"folds=False,15;side=None\\n"')
    source.write_text(publication_source, encoding="utf-8")
    refused = call("mapped", "bind-window", profile, source, status=None)
    require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in refused.stderr and not refused.stdout, refused)
    for verb, target in (("run-window", absent), ("resume-window", db)):
        refused = mixed_run(verb, target, status=None, expected=side_binding)
        require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in refused.stderr and not refused.stdout, refused)
    require(not absent.exists() and (state(db), attempts(db)) == saved, "asset refusal changed native state")

    source.unlink()
    require(json.loads(inspect(db, incarnation, expected=side_binding).stdout) == reopened, reopened)
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
        contracts = conn.execute(
            "SELECT required_outputs, scope_count FROM invocation WHERE task = 'total'"
        ).fetchall()
    require(contracts == [(None, 0)], contracts)
    print("scalar consumer retains original receipts and has no output contract or scope")

    source.write_text(publication_source, encoding="utf-8")
    write(publication_profile)
    publication = bind()
    requested, = publication["requested_coverage"]
    require(not publication["execution_authorized"] and "accepted_coverage" not in publication, publication)
    require(publication["required_inputs"] == side_binding["required_inputs"], publication)
    require(publication["exact_input_pin"] == side_binding["exact_input_pin"], publication)
    require(requested["utc_intervals"] == [
        {"start_utc": 1730606400, "end_utc": 1730613600, "offset_seconds": -14400},
        {"start_utc": 1730613600, "end_utc": 1730696400, "offset_seconds": -18000},
    ], requested)
    require(sum(r["end_utc"] - r["start_utc"] for r in requested["utc_intervals"]) == 25 * 3600, requested)
    require(requested["coordinate"]["partition"]["values"]["day_start_local"] == {
        "tag": "int", "decimal": "1730592000",
    }, requested)
    require(requested["slot"]["scope"]["partition"] == "civil-day:1730592000", requested)

    cas = root / "civil-cas"
    cas.mkdir(mode=0o700)
    civil = root / "civil.sqlite"
    wrong_side = publication | {"exact_input_pin": mapped["exact_input_pin"]}

    def publish(verb, target, *args, expected=publication, status=0):
        return mixed_run(
            verb, target, "--artifact-root", cas, *args, expected=expected, status=status,
        )

    wrong = publish("run-window", civil, expected=wrong_side, status=None)
    require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr and not civil.exists(), wrong)
    for invalid_day in (1730592001, 1733011200):  # non-midnight, then outside November
        write(publication_profile | {
            "selected_publication": proposed_output | {"day_start_local_seconds": invalid_day},
        })
        wrong = call("mapped", "bind-window", profile, source, status=None)
        require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr and not civil.exists(), wrong)

    write(publication_profile)
    (root / "fail-side").unlink()
    publish("run-window", civil, "--max-attempts", 1, status=1)
    civil_incarnation, _ = state(civil)
    for _ in range(2):
        publish("resume-window", civil, "--incarnation", civil_incarnation, "--max-attempts", 1, status=1)
    stopped = json.loads(inspect(civil, civil_incarnation, expected=publication).stdout)
    root_attempts = attempts(civil)
    require([row[0] for row in root_attempts] == ["first_hour", "second_hour", "side"], root_attempts)
    require(stopped["requested_coverage"] == [requested] and stopped["accepted_coverage"] == [], stopped)
    require(all(stopped["output_evidence"].values()) and not (root / "ran-with-side").exists(), stopped)
    require(not any(path.is_file() for path in cas.rglob("*")), "artifact created before sink attempt")

    # The alternate day has a valid pin of its own, but not for this run.
    write(publication_profile | {
        "selected_publication": proposed_output | {"day_start_local_seconds": 1730678400},
    })
    alternate_day = bind()
    require(alternate_day["plan_revision"] != publication["plan_revision"], alternate_day)
    wrong = publish("resume-window", civil, "--incarnation", civil_incarnation,
                    expected=alternate_day, status=None)
    require("resume plan does not match the retained ordinary DAG" in wrong.stderr, wrong)
    wrong = inspect(civil, civil_incarnation, expected=alternate_day, status=None)
    require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in wrong.stderr, wrong)
    write(publication_profile)
    wrong = publish("resume-window", civil, "--incarnation", incarnation, status=None)
    require("resume plan does not match the retained ordinary DAG" in wrong.stderr, wrong)
    require(attempts(civil) == root_attempts, "crossed resume changed attempts")
    require(json.loads(inspect(civil, civil_incarnation, expected=publication).stdout) == stopped, stopped)

    done = publish("resume-window", civil, "--incarnation", civil_incarnation)
    finished = attempts(civil)
    require(finished[:3] == root_attempts and len(finished) == 4, finished)
    name, attempt, revision, epoch, attempt_state = finished[-1]
    require((name, revision, epoch, attempt_state) == ("total", publication["plan_revision"], 1, "accepted"), finished)
    accepted = json.loads(inspect(civil, civil_incarnation, expected=publication).stdout)
    require(accepted["output_evidence"] == stopped["output_evidence"], accepted)
    require(accepted["requested_coverage"] == stopped["requested_coverage"], accepted)
    output, = accepted["accepted_coverage"]
    require(output["binding"] == requested["slot"]["binding"], output)
    require(output["coordinate"] == requested["slot"]["coordinate"], output)
    require(output["materialization_id"].startswith("materialization:sha256:"), output)
    receipt = output["receipt"]["completion"]
    require(receipt["fence"]["invocation"] == requested["invocation"], receipt)
    require(receipt["fence"]["deployment"]["incarnation"] == civil_incarnation, receipt)
    require(receipt["fence"]["attempt"] == attempt and receipt["fence"]["epoch"] == epoch, receipt)
    require(receipt["commit"] == f"local:{attempt}" and ("total", receipt["commit"], 1) in state(civil)[1], receipt)
    identity = "\0".join((
        "rustflow/native-materialization/v1", receipt["fence"]["deployment"]["namespace"],
        receipt["commit"], output["coordinate"],
    ))
    require(output["materialization_id"] == f"materialization:sha256:{sha256(identity.encode()).hexdigest()}", output)
    with sqlite3.connect(civil.as_uri() + "?mode=ro", uri=True) as conn:
        claim_row = conn.execute(
            """SELECT c.attempt, r.task, r.epoch, r.released, o.commit_id
               FROM mapped_window_sink_claim c JOIN write_reservation r USING (generation)
               JOIN attempt t ON t.id = c.attempt
               JOIN accepted a ON (a.run, a.revision, a.task, a.epoch)
                   = (t.run, t.revision, t.task, t.epoch)
               JOIN outcome_outbox o USING (commit_id)"""
        ).fetchall()
    require(claim_row == [(attempt, "total", 1, 1, receipt["commit"])], claim_row)
    artifact = output["artifact"]
    exact = b"folds=False,15;side=None\n"
    digest = sha256(exact).hexdigest()
    require(artifact["blob_digest"] == f"sha256:{digest}" and int(artifact["byte_count"]) == len(exact), artifact)
    blob, = (path for path in cas.rglob("*") if path.is_file())
    require(blob.read_bytes() == exact, blob)

    cas.rename(root / "offline-civil-cas")
    require(publish("resume-window", civil, "--incarnation", civil_incarnation).stdout == done.stdout,
            "settled resume changed the accepted evidence")
    source.rename(root / "offline-civil-source")
    offline = inspect(civil, civil_incarnation, expected=publication).stdout
    require(json.loads(offline) == accepted, offline)
    require(inspect(civil, civil_incarnation, expected=publication).stdout == offline, offline)
    require(attempts(civil) == finished, "offline replay changed attempts")

    (root / "offline-civil-source").rename(source)
    (root / "ran-with-side").unlink()
    (root / "fail-side").touch()
    # Provision an empty root for this independent run; the original CAS
    # remains offline rather than being reused by the failure control.
    cas.mkdir(mode=0o700)
    failed_civil = root / "failed-civil.sqlite"
    failed_run = publish("run-window", failed_civil, status=1)
    failed_incarnation, failed_rows = state(failed_civil)
    failed_cut = json.loads(inspect(failed_civil, failed_incarnation, expected=publication).stdout)
    require(failed_cut["requested_coverage"] == [requested] and failed_cut["accepted_coverage"] == [], failed_cut)
    require(failed_cut["output_evidence"]["reference"] is None and ("side", 0) in {
        (task, succeeded) for task, _, succeeded in failed_rows
    }, failed_cut)
    require(not (root / "ran-with-side").exists() and not any(path.is_file() for path in cas.rglob("*")), failed_cut)
    failed_attempts = attempts(failed_civil)
    require([row[0] for row in failed_attempts] == ["first_hour", "second_hour", "side"], failed_cut)
    wrong = publish("resume-window", failed_civil, "--incarnation", civil_incarnation, status=None)
    require("resume plan does not match the retained ordinary DAG" in wrong.stderr, wrong)
    failed_resume = publish("resume-window", failed_civil, "--incarnation", failed_incarnation, status=1)
    require(failed_resume.stdout == failed_run.stdout and attempts(failed_civil) == failed_attempts,
            "resume changed the original failed-input disposition")
    print("mapped civil stopped:", json.dumps(stopped, sort_keys=True))
    print("mapped civil accepted, verified bytes and source/CAS-offline replay:", offline.strip())
    print("mapped civil failed input:", json.dumps(failed_cut, sort_keys=True))
    if mixed_output or two_day_output:
        (root / "fail-side").unlink()
        paired_source = publication_source.replace(
            'assets=["daily:total"]', 'assets=["daily:total", "summary:total"]',
        ).replace(
            '    Path("ran-with-side").touch()\n    return b"folds=False,15;side=None\\n"',
            '    with Path("paired-invocations").open("a") as count:\n'
            '        count.write("sink\\n")\n'
            '    result = {"daily:total": b"day\\n"}\n'
            '    if not Path("missing-sibling").exists():\n'
            '        result["summary:total"] = b"whole\\n"\n'
            '    return result',
        )
        source.write_text(paired_source, encoding="utf-8")
        mixed_profile = side_profile | {
            "version": 2,
            "selected_mixed_publication": {
                "civil": proposed_output,
                "unpartitioned_asset": "summary:total",
            },
        }
        write(mixed_profile | {"version": 1})
        call("mapped", "bind-window", profile, source, status=None)
        write(mixed_profile)
        paired = bind()
        require(paired["version"] == 2 and "accepted_coverage" not in paired, paired)
        for field in ("required_inputs", "window_pin", "exact_input_pin"):
            require(paired[field] == side_binding[field], paired)
        day, whole = paired["requested_coverage"]
        require(day["coordinate"] == requested["coordinate"], day)
        require(day["utc_intervals"] == requested["utc_intervals"], day)
        require(whole["coordinate"]["partition"] is None, whole)
        require(whole["slot"]["scope"]["partition"] is None, whole)
        require(whole["invocation"] == day["invocation"], paired)
        require(whole["output_contract"] == day["output_contract"], paired)

        def paired_run(verb, db, cas, *args, status=0, expected=paired):
            return mixed_run(
                verb, db, "--artifact-root", cas, *args, expected=expected, status=status,
            )

        def prime(label, expected=paired):
            target, store = root / f"{label}.sqlite", root / f"{label}-cas"
            store.mkdir(mode=0o700)
            paired_run("run-window", target, store, "--max-attempts", 1, status=1, expected=expected)
            identity, _ = state(target)
            for _ in range(2):
                paired_run("resume-window", target, store, "--incarnation", identity,
                           "--max-attempts", 1, status=1, expected=expected)
            stopped = json.loads(inspect(target, identity, expected=expected).stdout)
            require(stopped["requested_coverage"] == expected["requested_coverage"], stopped)
            require(stopped["accepted_coverage"] == [] and all(stopped["output_evidence"].values()), stopped)
            require({row["commit"] for row in stopped["output_evidence"].values()}
                    == {commit for _, commit, success in state(target)[1] if success}, stopped)
            return target, store, identity, stopped

        target, store, identity, before = prime("mixed-success")
        done = paired_run("resume-window", target, store, "--incarnation", identity)
        after = json.loads(inspect(target, identity, expected=paired).stdout)
        require(after["output_evidence"] == before["output_evidence"], after)
        require(after["requested_coverage"] == before["requested_coverage"], after)
        actual_day, actual_whole = after["accepted_coverage"]
        require(actual_day["receipt"] == actual_whole["receipt"], after)
        attempt = attempts(target)[-1]
        receipt = actual_day["receipt"]["completion"]
        require(attempt == ("total", receipt["fence"]["attempt"], paired["plan_revision"], 1, "accepted"), receipt)
        require(receipt["fence"]["invocation"] == day["invocation"], receipt)
        require(receipt["fence"]["deployment"]["incarnation"] == identity, receipt)
        namespace = receipt["fence"]["deployment"]["namespace"]

        def blob_at(cas, data):
            return cas / namespace / f"blob-{sha256(data).hexdigest()}"

        for request, actual, data in ((day, actual_day, b"day\n"), (whole, actual_whole, b"whole\n")):
            require(actual["asset"] == request["asset"], actual)
            require(actual["binding"] == request["slot"]["binding"], actual)
            require(actual["coordinate"] == request["slot"]["coordinate"], actual)
            materialization = "\0".join((
                "rustflow/native-materialization/v1", namespace, receipt["commit"], actual["coordinate"],
            ))
            require(actual["materialization_id"] == f"materialization:sha256:{sha256(materialization.encode()).hexdigest()}", actual)
            require(actual["artifact"]["blob_digest"] == f"sha256:{sha256(data).hexdigest()}", actual)
            require(int(actual["artifact"]["byte_count"]) == len(data) and blob_at(store, data).read_bytes() == data, actual)
        store.rename(root / "offline-mixed-success-cas")
        require(paired_run("resume-window", target, store, "--incarnation", identity).stdout == done.stdout, done)
        source.rename(root / "offline-paired-source")
        require(json.loads(inspect(target, identity, expected=paired).stdout) == after, after)
        (root / "offline-paired-source").rename(source)

        def native_sink_rows(db):
            with sqlite3.connect(db) as conn:
                return conn.execute("""
                    SELECT t.id, t.epoch, t.state, r.generation, r.released, a.commit_id, o.commit_id
                    FROM attempt t JOIN mapped_window_sink_claim c ON c.attempt = t.id
                    JOIN write_reservation r USING (generation)
                    LEFT JOIN accepted a ON (a.run, a.revision, a.task, a.epoch)
                        = (t.run, t.revision, t.task, t.epoch)
                    LEFT JOIN outcome_outbox o USING (commit_id)
                """).fetchall()

        require(native_sink_rows(target) == [
            (attempt[1], 1, "accepted", 1, 1, receipt["commit"], receipt["commit"]),
        ], native_sink_rows(target))
        for failure in ("missing", "partial-stage"):
            failed, failed_store, failed_id, before = prime(f"mixed-{failure}")
            missing = root / "missing-sibling"
            obstruction = blob_at(failed_store, b"whole\n")
            if failure == "missing":
                missing.touch()
            else:
                # Existing directory at the *second* object's content address
                # makes the stock filesystem install fail after the first link.
                obstruction.mkdir()
            response = paired_run("resume-window", failed, failed_store, "--incarnation", failed_id, status=None)
            require(not response.stdout, response.stdout)
            if failure == "partial-stage":
                require("materialization output staging failed" in response.stderr, response.stderr)
                require(blob_at(failed_store, b"day\n").read_bytes() == b"day\n", failed_store)
                obstruction.rmdir()
            else:
                require(not blob_at(failed_store, b"day\n").exists(), failed_store)
                missing.unlink()
            require(not obstruction.exists(), failed_store)
            require(json.loads(inspect(failed, failed_id, expected=paired).stdout) == before, before)
            failed_attempt = attempts(failed)[-1]
            require(native_sink_rows(failed) == [(failed_attempt[1], 1, "dispatch", 1, 0, None, None)],
                    native_sink_rows(failed))
            # Put the original lease past its cutoff, not its state. Exercise
            # real installed expiry/recovery without the 35-second test sleep.
            with sqlite3.connect(failed) as conn:
                conn.execute("UPDATE attempt SET deadline = 0 WHERE id = ?", (failed_attempt[1],))
            invocations = (root / "paired-invocations").read_bytes()
            paired_run("resume-window", failed, failed_store, "--incarnation", failed_id, status=1)
            require((root / "paired-invocations").read_bytes() == invocations, "sink repeated after failure")
            rows = native_sink_rows(failed)
            require(len(rows) == 1 and rows[0][:2] == (failed_attempt[1], 1)
                    and rows[0][2] == "held"
                    and rows[0][3:] == (1, 0, None, None), rows)
            require(len(attempts(failed)) == 4, attempts(failed))
            require(json.loads(inspect(failed, failed_id, expected=paired).stdout) == before, before)
            print(f"mapped mixed {failure}: {response.stderr.strip()}, retained original {rows[0][2]} fence")
        print("mapped mixed accepted one receipt with independently named exact outputs:", json.dumps(after, sort_keys=True))
    if two_day_output:
        two_day_source = paired_source[:paired_source.index('    result = {"daily:total"')] + """\
    if Path("v3-interrupt").exists():
        import time
        Path("v3-interrupt-entered").write_bytes(b"once\\n")
        deadline = time.monotonic() + 15
        while not Path("v3-interrupt-release").exists():
            if time.monotonic() >= deadline:
                raise RuntimeError("interruption fixture was not released")
            time.sleep(0.01)
    result = {
        "whole-asset": b"v3:whole",
        "civil-day:1730764800": b"v3:Nov5",
        "civil-day:1730592000": b"v3:Nov3",
    }
    if Path("v3-missing").exists():
        del result["whole-asset"]
    if Path("v3-crossed").exists() or Path("v3-duplicate").exists():
        # Inject corruption at serialization, after the Python key-set check.
        # No modification to any installed file. The native decoder must
        # reject both the foreign Nov 4 slot and a duplicate JSON key.
        import __main__ as worker
        encode = worker._encode
        def damaged(reply):
            frame = encode(reply)
            assert reply["version"] == 3
            if Path("v3-crossed").exists():
                return frame.replace(b"civil-day:1730764800", b"civil-day:1730678400")
            return frame.replace(
                b'"slots":{', b'"slots":{"civil-day:1730592000":{"bytes_hex":"ff"},', 1,
            )
        worker._encode = damaged
    return result
"""
        source.write_text(two_day_source, encoding="utf-8")
        selection = mixed_profile["selected_mixed_publication"] | {
            "second_day_start_local_seconds": 1730764800,
        }
        two_day_profile = side_profile | {"version": 3, "selected_two_day_publication": selection}
        for invalid in (
            two_day_profile | {"version": 2},
            two_day_profile | {"selected_mixed_publication": mixed_profile["selected_mixed_publication"]},
            two_day_profile | {"selected_two_day_publication": selection | {
                "second_day_start_local_seconds": 1730592000,
            }},
        ):
            write(invalid)
            response = call("mapped", "bind-window", profile, source, status=None)
            print("v3 unsupported profile refused:", response.stderr.strip())
        write(two_day_profile)
        triple = bind()
        require(triple["version"] == 3 and "accepted_coverage" not in triple, triple)
        for field in ("window_pin", "exact_input_pin", "required_inputs"):
            require(triple[field] == paired[field], triple)
        first, second, sibling = triple["requested_coverage"]
        keys = ["civil-day:1730592000", "civil-day:1730764800", "whole-asset"]
        require([row["slot_key"] for row in (first, second, sibling)] == keys, triple)
        require(first["asset"] == second["asset"] == day["asset"] == "daily:total", triple)
        require(first["coordinate"] == day["coordinate"] and first["utc_intervals"] == day["utc_intervals"], first)
        require(sum(i["end_utc"] - i["start_utc"] for i in first["utc_intervals"]) == 25 * 3600, first)
        require(second["day_start_local_seconds"] == 1730764800, second)
        require(second["utc_intervals"] == [
            {"start_utc": 1730782800, "end_utc": 1730869200, "offset_seconds": -18000},
        ], second)
        require(sibling["coordinate"] == whole["coordinate"]
                and sibling["slot"]["scope"]["partition"] is None, sibling)
        require(len({row["slot"]["coordinate"] for row in (first, second, sibling)}) == 3, triple)
        require(len({row["slot"]["binding"] for row in (first, second, sibling)}) == 3, triple)

        if registered:
            registry = root / "partitions"
            declaration_file = root / "partition-record.json"
            serial = 0

            def registry_command(verb, path, *args):
                nonlocal serial
                serial += 1
                return json.loads(call("mapped", verb, path, *args, f"command:r128:{serial:032x}").stdout)

            def register(kind, payload):
                declaration_file.write_text(json.dumps({"kind": kind, "payload": payload}), encoding="utf-8")
                declaration_file.chmod(0o600)
                return registry_command("register-partition", registry, declaration_file)["record_id"]

            def scalar(seconds):
                return {"tag": "int", "decimal": str(seconds)}

            def membership(members, previous=None, retired=()):
                # Active but absent from every sparse space, inside the month.
                seconds = [row["utc_seconds"] for row in members] + [1730782800]
                return register("partition_membership", {
                    "axis": "utc_seconds", "value_type": "INT", "previous_revision_id": previous,
                    "active_values": [scalar(n) for n in sorted(seconds)],
                    "retired_values": [scalar(n) for n in retired],
                })

            def space(member_revision, members):
                return register("partition_space", {
                    "axes": ["utc_seconds"],
                    "members": [{"utc_seconds": scalar(row["utc_seconds"])} for row in members],
                    "axis_definitions": {
                        "utc_seconds": {"kind": "DYNAMIC", "membership_revision_id": member_revision},
                    },
                })

            workspace = registry_command("init-partitions", registry)["workspace_id"]
            original_membership = membership(fold_members)
            original_space = space(original_membership, fold_members)
            registry_pin = {"registry": str(registry), "workspace_id": workspace, "space_revision": original_space}
            two_day_profile |= {"registered_source": registry_pin}
            # Prove this exact registration with the existing scalar route,
            # not a mock, an inline list, or a v3 profile rejected on syntax.
            write(side_profile | {"registered_source": registry_pin})
            source.write_text(UNPARTITIONED_SOURCE, encoding="utf-8")
            scalar_pin = bind()
            require(scalar_pin["membership_revision"] == original_membership, scalar_pin)
            require(scalar_pin["source_space_revision"] == original_space, scalar_pin)
            require(scalar_pin["required_inputs"] == triple["required_inputs"], scalar_pin)
            print(f"registered scalar proof: {workspace=} {original_membership=} {original_space=}")
            source.write_text(two_day_source, encoding="utf-8")
            write(two_day_profile)
            if registered == "baseline":
                refused = call("mapped", "bind-window", profile, source, status=None)
                require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in refused.stderr and not refused.stdout, refused)
                print("registered v3 baseline refusal:", refused.stderr.strip())
                return
            source.write_text(paired_source, encoding="utf-8")
            write(mixed_profile | {"registered_source": registry_pin})
            refused = call("mapped", "bind-window", profile, source, status=None)
            require("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH" in refused.stderr and not refused.stdout, refused)
            source.write_text(two_day_source, encoding="utf-8")
            write(two_day_profile)
            inline = triple
            triple = bind()
            require(triple["window_pin"] == scalar_pin["window_pin"] != inline["window_pin"], triple)
            require(triple["plan_revision"] != inline["plan_revision"], triple)
            for field in ("membership_revision", "source_space_revision", "required_inputs", "exact_input_pin"):
                require(triple[field] == scalar_pin[field], triple)
            for request, old_request in zip(triple["requested_coverage"], inline["requested_coverage"], strict=True):
                require(request["slot_key"] == old_request["slot_key"]
                        and request["slot"]["coordinate"] == old_request["slot"]["coordinate"]
                        and request["slot"]["scope"] == old_request["slot"]["scope"], request)
            first, second, sibling = triple["requested_coverage"]

        def run_v3(target, store, identity, status=0):
            return paired_run("resume-window", target, store, "--incarnation", identity,
                              expected=triple, status=status)

        def assert_v3_slots(request, accepted):
            actual = accepted["accepted_coverage"]
            require([row["slot_key"] for row in actual] == keys, actual)
            require(accepted["requested_coverage"] == request["requested_coverage"], accepted)
            require(len({row["materialization_id"] for row in actual}) == 3, actual)
            for planned, got in zip(request["requested_coverage"], actual, strict=True):
                require(got["receipt"] == actual[0]["receipt"], got)
                require(got["asset"] == planned["asset"] and got["binding"] == planned["slot"]["binding"]
                        and got["coordinate"] == planned["slot"]["coordinate"], got)

        target, store, identity, before = prime("v3-success", triple)
        if registered:
            # Add another hour, then retire the original second fold. Bind the
            # same producer names in the new profile to isolate membership
            # changes from graph/source changes.
            replacement = fold_members[1] | {"utc_seconds": 1730619000}
            expanded = [*fold_members, replacement]
            added = membership(expanded, original_membership)
            same_tuples_space = space(added, fold_members)
            fresh_members = [fold_members[0], replacement]
            retired = membership(fresh_members, added, retired=[fold_members[1]["utc_seconds"]])
            fresh_space = space(retired, fresh_members)

            def with_space(space_revision, members):
                return two_day_profile | {
                    "members": members, "registered_source": registry_pin | {"space_revision": space_revision},
                }

            def snapshot(db):
                with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
                    return tuple(conn.iterdump())

            count_path = root / "paired-invocations"
            saved_attempts = attempts(target)
            saved = snapshot(target), count_path.read_bytes()
            require(json.loads(inspect(target, identity, expected=triple).stdout) == before, before)
            other_registry = root / "other-partitions"
            other_workspace = registry_command("init-partitions", other_registry)["workspace_id"]
            absent = root / "fenced-v3.sqlite"
            for label, crossed_profile, diagnostic in (
                ("registry", two_day_profile | {"registered_source": registry_pin | {"registry": str(other_registry)}},
                 "ORDINARY_PARTITION_REGISTRY_MISMATCH"),
                ("space", with_space(fresh_space, fold_members), "ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH"),
            ):
                write(crossed_profile)
                for response in (
                    call("mapped", "bind-window", profile, source, status=None),
                    paired_run("run-window", absent, store, expected=triple, status=None),
                    run_v3(target, store, identity, status=None),
                    inspect(target, identity, expected=triple, status=None),
                ):
                    require(diagnostic in response.stderr and not response.stdout, response)
                print(f"registered v3 crossed {label} refused: {diagnostic}")
            require(other_workspace != workspace and not absent.exists(), absent)

            for candidate, expected_membership in (
                (with_space(same_tuples_space, fold_members), added),
                (with_space(fresh_space, fresh_members), retired),
            ):
                write(candidate)
                fresh = bind()
                require(fresh["membership_revision"] == expected_membership, fresh)
                require(fresh["source_space_revision"] == candidate["registered_source"]["space_revision"], fresh)
                require(fresh["graph_revision"] == triple["graph_revision"], fresh)
                require(fresh["window_pin"] != triple["window_pin"] and fresh["plan_revision"] != triple["plan_revision"], fresh)
                require([row["utc_seconds"] for row in fresh["required_inputs"][:-1]]
                        == [row["utc_seconds"] for row in candidate["members"]], fresh)
                # First cross old pins with the newer source; then bring all
                # the correct newer pins to the wrong retained database.
                for expected, diagnostic in (
                    (triple, "ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH"),
                    (fresh, "resume plan does not match the retained ordinary DAG"),
                ):
                    response = paired_run("resume-window", target, store, "--incarnation", identity,
                                          expected=expected, status=None)
                    require(diagnostic in response.stderr and not response.stdout, response)
                    response = inspect(target, identity, expected=expected, status=None)
                    require(not response.stdout and response.stderr.strip(), response)
                print("registered v3 newer membership fenced from original:",
                      expected_membership, fresh["source_space_revision"], fresh["plan_revision"])
            require((snapshot(target), count_path.read_bytes()) == saved, "crossed proof changed original")

            fresh_db, fresh_cas = root / "fresh-v3.sqlite", root / "fresh-v3-cas"
            fresh_cas.mkdir(mode=0o700)
            paired_run("run-window", fresh_db, fresh_cas, expected=fresh)
            fresh_id, _ = state(fresh_db)
            fresh_report = json.loads(inspect(fresh_db, fresh_id, expected=fresh).stdout)
            assert_v3_slots(fresh, fresh_report)
            fresh_receipt = fresh_report["accepted_coverage"][0]["receipt"]["completion"]
            require(fresh_id != identity and set(fresh_report["output_evidence"]) == {"first", "second", "reference"},
                    fresh_report)
            require(fresh_receipt["fence"]["deployment"]["incarnation"] == fresh_id
                    and fresh_receipt["fence"]["invocation"]["revision"] == fresh["plan_revision"], fresh_receipt)
            write(two_day_profile)
            require(json.loads(inspect(target, identity, expected=triple).stdout) == before, before)
            require(snapshot(target) == saved[0], "fresh selection changed original")
            print("registered v3 fresh receipt:", json.dumps(fresh_report, sort_keys=True))
        done = run_v3(target, store, identity)
        after = json.loads(inspect(target, identity, expected=triple).stdout)
        require(after["output_evidence"] == before["output_evidence"], after)
        assert_v3_slots(triple, after)
        actual = after["accepted_coverage"]
        receipt = actual[0]["receipt"]["completion"]
        if registered:
            require(receipt["commit"] != fresh_receipt["commit"], receipt)
        attempt = receipt["fence"]["attempt"]
        require(receipt["fence"]["invocation"] == first["invocation"]
                and receipt["fence"]["deployment"]["incarnation"] == identity, receipt)
        require(native_sink_rows(target) == [
            (attempt, 1, "accepted", 1, 1, receipt["commit"], receipt["commit"]),
        ], native_sink_rows(target))
        for got, data in zip(actual, (b"v3:Nov3", b"v3:Nov5", b"v3:whole"), strict=True):
            materialization = "\0".join((
                "rustflow/native-materialization/v1", namespace, receipt["commit"], got["coordinate"],
            ))
            require(got["materialization_id"] == f"materialization:sha256:{sha256(materialization.encode()).hexdigest()}", got)
            require(got["artifact"]["blob_digest"] == f"sha256:{sha256(data).hexdigest()}", got)
            require(int(got["artifact"]["byte_count"]) == len(data)
                    and blob_at(store, data).read_bytes() == data, got)
        store.rename(root / "offline-v3-cas")
        if registered:
            require(attempts(target)[:-1] == saved_attempts, attempts(target))
            require(after["required_inputs"] == triple["required_inputs"]
                    and after["membership_revision"] == original_membership
                    and after["source_space_revision"] == original_space, after)
            settled = snapshot(target), count_path.read_bytes()
            unavailable = root / "offline-partitions"
            registry.rename(unavailable)
            try:
                for response in (
                    call("mapped", "bind-window", profile, source, status=None),
                    paired_run("run-window", absent, store, expected=triple, status=None),
                    run_v3(target, store, identity, status=None),
                    inspect(target, identity, expected=triple, status=None),
                ):
                    require(not response.stdout and response.stderr.strip(), response)
                    print("registered v3 unavailable registry refused:", response.stderr.strip())
                require(not absent.exists() and not registry.exists(), absent)
                require((snapshot(target), count_path.read_bytes()) == settled, "registry loss changed original")
            finally:
                unavailable.rename(registry)
        require(run_v3(target, store, identity).stdout == done.stdout, done)
        if registered:
            require((snapshot(target), count_path.read_bytes()) == settled, "settled resume changed original")
        source.rename(root / "offline-v3-source")
        for _ in range(2):
            require(json.loads(inspect(target, identity, expected=triple).stdout) == after, after)
        (root / "offline-v3-source").rename(source)
        print("v3 offline original receipt and exact slot evidence:", json.dumps(after, sort_keys=True))

        for failure in ("missing", "duplicate", "crossed", "partial-stage"):
            target, store, identity, before = prime(f"v3-{failure}", triple)
            marker = root / f"v3-{failure}"
            first_blob = blob_at(store, b"v3:Nov3")
            obstruction = blob_at(store, b"v3:Nov5")
            if failure == "partial-stage":
                obstruction.mkdir()
            else:
                marker.touch()
            response = run_v3(target, store, identity, status=None)
            print(f"v3 {failure} original response ({response.returncode}): {response.stderr.strip()}", flush=True)
            require(not response.stdout, response.stdout)
            if failure == "partial-stage":
                require("materialization output staging failed" in response.stderr, response.stderr)
                require(first_blob.read_bytes() == b"v3:Nov3", first_blob)
                obstruction.rmdir()
            else:
                require("local worker exchange did not complete safely" in response.stderr, response.stderr)
                require(not list((store / namespace).glob("blob-*")), store)
                marker.unlink()
            require(not blob_at(store, b"v3:whole").exists() and not obstruction.exists(), store)
            require(json.loads(inspect(target, identity, expected=triple).stdout) == before, before)
            terminal = attempts(target)[-1]
            require(native_sink_rows(target) == [(terminal[1], 1, "dispatch", 1, 0, None, None)],
                    native_sink_rows(target))
            with sqlite3.connect(target) as conn:
                count, = conn.execute("SELECT scope_count FROM invocation WHERE task='total'").fetchone()
                require(count == 3, count)
                # Advance only the original lease's cutoff, not its authority.
                conn.execute("UPDATE attempt SET deadline = 0 WHERE id = ?", (terminal[1],))
            invocations = (root / "paired-invocations").read_bytes()
            run_v3(target, store, identity, status=1)
            require((root / "paired-invocations").read_bytes() == invocations, "v3 sink repeated")
            require(native_sink_rows(target) == [(terminal[1], 1, "held", 1, 0, None, None)],
                    native_sink_rows(target))
            require(len(attempts(target)) == 4, attempts(target))
            require(json.loads(inspect(target, identity, expected=triple).stdout) == before, before)
            print(f"v3 {failure} retained the original three-scope hold")

        if registered:
            print("stock SQLite registered v3 exact membership and original receipt passed")
            return

        target, store, identity, before = prime("v3-interrupted", triple)
        (root / "v3-interrupt").touch()
        command = [
            flow, "mapped", "resume-window", profile, source, "--db", target,
            "--window-pin", triple["window_pin"], "--plan-revision", triple["plan_revision"],
            "--exact-input-pin", triple["exact_input_pin"], "--artifact-root", store,
            "--incarnation", identity,
        ]
        with subprocess.Popen(
            command, cwd=root, env=environment, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        ) as cli:
            try:
                wait_for(root / "v3-interrupt-entered", cli)
                [(attempt, epoch, phase, generation, released, commit, outbox)] = native_sink_rows(target)
                require((epoch, phase, generation, released, commit, outbox)
                        == (1, "dispatch", 1, 0, None, None), native_sink_rows(target))
                children = Path(f"/proc/{cli.pid}/task/{cli.pid}/children")
                [child] = children.read_text().split()
                pid = int(child)
                fd = os.pidfd_open(pid)
                try:
                    engine = Path(f"/proc/{pid}/exe").resolve(strict=True)
                    require(engine.name == "flow-local" and engine.is_relative_to(flow.parents[1]), engine)
                    require(children.read_text().split() == [child], "native supervisor changed")
                    signal.pidfd_send_signal(fd, signal.SIGKILL)
                finally:
                    os.close(fd)
                stdout, stderr = cli.communicate(timeout=8)
                require(cli.returncode != 0 and not stdout, (cli.returncode, stdout, stderr))
            finally:
                (root / "v3-interrupt-release").touch()
                if cli.poll() is None:
                    cli.kill()
        with sqlite3.connect(target.as_uri() + "?mode=ro", uri=True) as conn:
            deadline, = conn.execute("SELECT deadline FROM attempt WHERE id = ?", (attempt,)).fetchone()
        time.sleep(max(0, (deadline + 50) / 1000 - time.time()))
        invocations = (root / "paired-invocations").read_bytes()
        run_v3(target, store, identity, status=1)
        require((root / "paired-invocations").read_bytes() == invocations, "interrupted sink repeated")
        require(native_sink_rows(target) == [(attempt, 1, "held", 1, 0, None, None)],
                native_sink_rows(target))
        require(len(attempts(target)) == 4 and not list((store / namespace).glob("blob-*")), target)
        require(json.loads(inspect(target, identity, expected=triple).stdout) == before, before)
        print("v3 supervisor interruption retained the original hold after natural expiry")
    print("stock SQLite monthly DATA window passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--mixed-output", action="store_true")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--two-day-output", action="store_true")
    modes.add_argument("--registered-v3", choices=("baseline", "candidate"))
    args = parser.parse_args()
    with TemporaryDirectory(prefix="rf-ordinary-window-") as temp:
        root = Path(temp)
        flow, env = install_sqlite_venv(root, args.wheel.resolve(strict=True))
        exercise(root, flow, env, mixed_output=args.mixed_output,
                 two_day_output=args.two_day_output or bool(args.registered_v3), registered=args.registered_v3)
