#!/usr/bin/env python3
"""Retain the public seven-request reuse journey and its refusal lifecycle."""

import argparse
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent / "tests"))
from test_workflow_reuse import WorkflowReuse
from test_source_cli import PROFILE


def dump(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def durable(workspace):
    result = {}
    with sqlite3.connect(
        f"file:{workspace / 'metadata.sqlite'}?mode=ro", uri=True
    ) as db:
        db.row_factory = sqlite3.Row
        for table in (
            "workspace_header",
            "source_commands",
            "constructions",
            "launches",
            "workflows",
            "workflow_tasks",
            "runtime_admissions",
            "task_completions",
        ):
            rows = []
            for row in db.execute(f"SELECT * FROM {table}"):
                item = dict(row)
                for key, value in item.items():
                    if isinstance(value, bytes):
                        item[key] = json.loads(value)
                rows.append(item)
            result[table] = rows
        result["facts"] = [
            dict(row)
            for row in db.execute(
                "SELECT sequence,entity_id,kind,incarnation,owner_generation FROM facts ORDER BY sequence"
            )
        ]
    return result


def summarize(out):
    sequence = json.loads((out / "sequence.json").read_text())
    requests = []
    for observation in sequence["observations"]:
        if observation.get("exit_code"):
            (out / "failed-request.stderr.txt").write_text(
                observation.get("stderr", "")
            )
            (out / "failed-request.stdout.txt").write_text(
                observation.get("stdout", "")
            )
        events = []
        for line in observation.get("stderr", "").splitlines():
            if line.startswith('{"remaining":'):
                events.append(json.loads(line))
        starts = [
            i for i, event in enumerate(events) if event["work_trace"] == "begin:start"
        ]
        if not starts:
            continue
        events = events[starts[-1] :]
        for i in range(1, len(events)):
            if events[i]["remaining"] > events[i - 1]["remaining"]:
                events = events[:i]
                break
        costs = {}
        stack = []
        previous = events[0]["remaining"]
        for event in events:
            label = event["work_trace"]
            context = stack[-1] if stack else "preparation-outside-load"
            costs[context] = costs.get(context, 0) + previous - event["remaining"]
            previous = event["remaining"]
            if label.startswith("cache-miss:"):
                stack.append(label.removeprefix("cache-miss:"))
            elif label.startswith("loaded:"):
                name = label.removeprefix("loaded:")
                if stack and stack[-1] == name:
                    stack.pop()
        requests.append(
            dict(
                argv=observation["argv"],
                exit_code=observation["exit_code"],
                stages=[e for e in events if e["work_trace"].startswith("begin:")],
                exclusive_load_costs=sorted(costs.items(), key=lambda pair: -pair[1]),
                events=events,
            )
        )
    dump(out / "preparation-trace.json", requests)
    dump(out / "last-preparation-trace.json", requests[-1] if requests else None)
    state = json.loads((out / "at-stop.json").read_text())
    summary = dict(
        workspace_header=state["workspace_header"],
        source_commands=state["source_commands"],
        constructions=[
            dict(
                intent_id=row["intent_id"],
                state=row["state"],
                last_sequence=row["last_sequence"],
            )
            for row in state["constructions"]
        ],
        launches=[
            dict(
                launch_id=row["launch_id"],
                state=row["state"],
                last_sequence=row["last_sequence"],
            )
            for row in state["launches"]
        ],
        workflows=state["workflows"],
        admissions=len(state["runtime_admissions"]),
        active_admissions=[
            row["command_id"]
            for row in state["runtime_admissions"]
            if row["state"] == "ADMITTED"
        ],
        completions=len(state["task_completions"]),
    )
    dump(out / "state-summary.json", summary)
    print(
        json.dumps(
            dict(
                out=str(out),
                requests=[
                    dict(
                        exit_code=r["exit_code"],
                        stages=r["stages"],
                        costs=r["exclusive_load_costs"][:8],
                    )
                    for r in requests
                ],
            ),
            indent=2,
        )
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--summarize-existing", action="store_true")
    args = parser.parse_args()
    if args.summarize_existing:
        summarize(args.out)
        return
    args.out.mkdir(parents=True, exist_ok=False)
    WorkflowReuse.setUpClass()
    case = WorkflowReuse("test_combined_coordinate_selection_history_remains_usable")
    # Explicitly retained fixture: no TemporaryDirectory finalizer or cleanup.
    case.root = args.out.resolve() / "run"
    case.root.mkdir()
    case.workspace = case.root / "workspace"
    case.source = case.root / "ordinary source.py"
    case.marker = case.root / "body"
    initialized = subprocess.run(
        [
            str(case.flow),
            "init",
            "--workspace",
            str(case.workspace),
            "--profile",
            str(PROFILE),
            "--candidate-profile",
            "--intent",
            "command:r128:" + "a" * 32,
            "--json",
        ],
        capture_output=True,
        text=True,
        timeout=20,
    )
    case.assertEqual(initialized.returncode, 0, initialized.stdout + initialized.stderr)
    try:
        case.test_combined_coordinate_selection_history_remains_usable()
        sequence = "PASSED"
    except AssertionError as error:
        sequence = str(error)
    dump(args.out / "at-stop.json", durable(case.workspace))
    dump(
        args.out / "sequence.json",
        dict(result=sequence, observations=case.observations),
    )
    case.reuse_enabled = False
    subsequent = case.call(intent="command:r128:" + f"{1399:032x}")
    dump(
        args.out / "subsequent.json",
        dict(
            exit_code=subsequent.returncode,
            stdout=subsequent.stdout,
            stderr=subsequent.stderr,
        ),
    )
    dump(args.out / "after-subsequent.json", durable(case.workspace))
    summarize(args.out)


if __name__ == "__main__":
    main()
