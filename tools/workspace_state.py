#!/usr/bin/env python3
"""Validate private workspace state and derive its current handoff.

The caller chooses the state file explicitly. Contract references are relative to
the workspace (the parent of .todo), not a search through ancestor directories.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
from pathlib import Path, PurePosixPath
import re
import sys


STATUS = {"NOT_STARTED", "IN_PROGRESS", "BLOCKED", "DONE", "NOT_SELECTED"}
SOURCE = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")


def unique_object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate JSON key: {key}")
        obj[key] = value
    return obj


def load(path):
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)


def text(value, name):
    if not isinstance(value, str) or not value.strip() or any(ord(c) < 32 for c in value):
        raise ValueError(f"invalid {name}: expected nonempty single-line text")


def relative(value, name):
    text(value, name)
    path = PurePosixPath(value)
    if path.is_absolute() or ".." in path.parts or path.as_posix() != value or value == ".":
        raise ValueError(f"invalid {name}: expected a workspace-relative path")
    return path


def source_ref(value, name):
    if not isinstance(value, str) or SOURCE.fullmatch(value) is None:
        raise ValueError(f"invalid {name}: expected full Git object ID")


def definition_ids(workspace, path):
    payload = load(workspace / relative(path, "contract file"))
    records = payload["tasks"]
    ids = [entry["task_id"] if "task_id" in entry else entry["id"] for entry in records]
    if len(ids) != len(set(ids)):
        raise ValueError(f"duplicate task ID in {path}")
    return set(ids)


def validate(path):
    state = load(path)
    if type(state["schema_version"]) is not int or state["schema_version"] != 1:
        raise ValueError("unsupported state schema_version")
    updated = datetime.fromisoformat(state["updated"])
    if updated.tzinfo is None:
        raise ValueError("updated must contain a time zone")
    workspace = path.parent.parent
    plan = state["plan"]
    plan_record = load(workspace / relative(plan, "contract file"))
    current_release = plan_record.get("schema_version") == 2
    if current_release:
        if state.get("authority") != plan_record.get("authority", {}).get("id"):
            raise ValueError("workspace authority must match the current catalog")
        if state.get("inherited_contracts"):
            raise ValueError("current release cannot inherit retired contract catalogs")
    catalogs = [plan, *state.get("inherited_contracts", [])]
    if len(catalogs) != len(set(catalogs)):
        raise ValueError("duplicate contract catalog")
    ids_by_file = {catalog: definition_ids(workspace, catalog) for catalog in catalogs}
    tasks = state["tasks"]
    if not isinstance(tasks, dict):
        raise ValueError("tasks must be keyed by task ID")
    missing = set().union(*ids_by_file.values()) - tasks.keys()
    if missing:
        raise ValueError(f"missing task IDs: {', '.join(sorted(missing))}")
    if current_release and tasks.keys() - ids_by_file[plan]:
        raise ValueError("workspace contains tasks outside the current catalog")
    for task_id, record in tasks.items():
        status = record["status"]
        if status not in STATUS:
            raise ValueError(f"invalid task status: {task_id}")
        ref = record.get("contract_ref")
        if (current_release or task_id.startswith("LF-")) and ref is None:
            raise ValueError(f"missing contract_ref: {task_id}")
        file, fragment = (plan, task_id) if ref is None else ref.rsplit("#", 1)
        if current_release and file != plan:
            raise ValueError(f"contract_ref is outside the current catalog: {task_id}")
        if file not in ids_by_file:
            ids_by_file[file] = definition_ids(workspace, file)
        if fragment != task_id or task_id not in ids_by_file[file]:
            raise ValueError(f"unknown contract: {task_id}")
        if "remaining" in record:
            text(record["remaining"], f"remaining exit for {task_id}")
    selected = state["selected"]
    if selected["task_id"] not in tasks:
        raise ValueError("unknown selected task")
    text(selected["increment"], "selected increment")
    text(state["next_action"], "next action")
    source = state["integrated_source"]
    relative(source["repository"], "integrated repository")
    source_ref(source["commit"], "integrated commit")
    if current_release and source.get("verification") not in {
        "REPORTED_NOT_VERIFIED", "OBSERVED_IN_LIVE_WORKSPACE"
    }:
        raise ValueError("current workspace must state its source verification")
    if state.get("historical_context"):
        relative(state["historical_context"], "historical context")
    for field in ("development", "artifacts", "installed"):
        if field in state.get("source_reconciliation", {}):
            text(state["source_reconciliation"][field], f"current {field}")
    for kind in ("holds", "blockers"):
        for item in state[kind]:
            if not item["tasks"] or any(task not in tasks for task in item["tasks"]):
                raise ValueError(f"invalid affected {kind} tasks")
            for key in ("condition", "resolution"):
                text(item[key], f"{kind} {key}")
            if "since" in item and datetime.fromisoformat(item["since"]).tzinfo is None:
                raise ValueError(f"{kind} since must contain a time zone")
    if pilot := state.get("delivery_pilot"):
        if pilot["phase"] not in {"shadow", "refill", "paused"}:
            raise ValueError("unknown delivery pilot phase")
        text(pilot["authority"], "delivery pilot authority")
        text(pilot["verification"], "shared delivery verification")
        seen_outcomes = set()
        cases = {item["task_id"]: set(item.get("acceptance_ids", ())) for item in plan_record["tasks"]}
        for item in pilot["outcomes"]:
            task = item["task_id"]
            if task in seen_outcomes or item["case"] not in cases.get(task, ()):
                raise ValueError("duplicate pilot task or unknown acceptance case")
            seen_outcomes.add(task)
            if item["state"] not in {"active", "ready", "parked", "evidenced"}:
                raise ValueError("unknown delivery outcome state")
            for key in ("assertion", "owner", "next"):
                text(item[key], f"delivery outcome {key}")
            if "evidence" in item:
                relative(item["evidence"], "delivery outcome evidence")
        if sum(item["state"] == "active" for item in pilot["outcomes"]) > 2:
            raise ValueError("delivery pilot has more than two active outcomes")
    seen_jobs = set()
    for job in state["jobs"]:
        job_id = job["id"]
        text(job_id, "job identity")
        if job_id in seen_jobs or job["task_id"] not in tasks:
            raise ValueError(f"duplicate job or unknown owner task: {job_id}")
        seen_jobs.add(job_id)
        source_ref(job["base"], "job base")
        relative(job["checkout"], "job checkout")
        relative(job["result"], "job result")
        if "active" in job and type(job["active"]) is not bool:
            raise ValueError(f"invalid active flag for {job_id}")
        for key in ("owner", "observed"):
            text(job[key], f"job {key}")
    return state


def render(state):
    selected = state["selected"]
    task_id = selected["task_id"]
    status = state["tasks"][task_id]["status"]
    source = state["integrated_source"]
    lines = ["# Current workspace handoff", "", "Generated from `state.json`.", "",
             f"**Selected:** {task_id} ({status}) — {selected['increment']}",
             f"**Next:** {state['next_action']}",
             f"**State updated:** {state['updated']}"]
    if state.get("authority"):
        lines += [f"**Authority:** {state['authority']} — adopted initial-release scope."]
    if source.get("verification") == "REPORTED_NOT_VERIFIED":
        lines += [f"**Last reported integrated source:** `{source['repository']}` at "
                  f"`{source['commit']}`; not verified against the live checkout."]
    else:
        lines += [f"**Integrated source:** `{source['repository']}` at `{source['commit']}`"]
    reconciliation = state.get("source_reconciliation", {})
    for key, label in (("development", "Development"), ("artifacts", "Artifact evidence"),
                       ("installed", "Supported installed boundary")):
        if key in reconciliation:
            lines.append(f"**{label}:** {reconciliation[key]}")
    if state.get("historical_context"):
        history = PurePosixPath(state["historical_context"])
        link = (history.relative_to(".todo") if history.is_relative_to(".todo")
                else PurePosixPath("..") / history)
        lines += ["", f"[Prior work and worker inventory]({link.as_posix()}). "
                  "Retained job and validation records are indexed in [the ledger](state.json)."]
    if pilot := state.get("delivery_pilot"):
        lines += ["", f"## Delivery pilot — {pilot['phase']}", "", pilot["authority"], ""]
        for item in pilot["outcomes"]:
            proof = f" [Evidence](../{item['evidence']})" if "evidence" in item else ""
            lines.append(f"- {item['task_id']} / {item['case']} ({item['state']}, {item['owner']}): "
                         f"{item['assertion']} Next: {item['next']}{proof}")
        lines += ["", f"**Shared verification:** {pilot['verification']}"]
    for name in ("blockers", "holds"):
        if state[name]:
            lines += ["", f"## {name.title()}", ""]
            for item in state[name]:
                tasks = ", ".join(item["tasks"])
                since = f" Recorded since {item['since']}." if "since" in item else ""
                lines.append(f"- {tasks}: {item['condition']} Resolution: {item['resolution']}{since}")
    current = state.get("authority") == "R32-INITIAL-RELEASE"
    jobs = [job for job in state["jobs"] if not current or job.get("active")]
    if jobs or current:
        lines += ["", "## Live assignments" if current else "## Jobs", ""]
        if not jobs:
            lines.append("None recorded.")
        for job in jobs:
            lines.append(f"- {job['task_id']} `{job['id']}` ({job['owner']}): {job['observed']} "
                         f"Source: `{job['checkout']}` at `{job['base']}`; result: `{job['result']}`.")
    if current:
        lines += ["", "## Remaining initial-beta exits", ""]
        for task, record in sorted(state["tasks"].items()):
            if record["status"] != "DONE":
                file, fragment = record["contract_ref"].rsplit("#", 1)
                label = f"[{task}](../{file}#{fragment})"
                lines.append(f"- {label} ({record['status']}): " +
                             record.get("remaining", "See the adopted exit criteria."))
    return "\n".join(lines) + "\n"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("action", choices=("check", "render"))
    args = parser.parse_args(argv)
    try:
        state = validate(args.state.absolute())
    except (KeyError, TypeError, ValueError, OSError) as exc:
        print(f"Invalid workspace state: {exc}", file=sys.stderr)
        return 1
    if args.action == "render":
        print(render(state), end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
