import json
import os
import uuid
from pathlib import Path

from rflow.local import Recovery, defer, recovery, run_context, task

POLL_MS = 2000


# The remote system's client. Replace these three functions with calls to
# your system's API. This stand-in keeps its jobs in the directory named by
# EXTERNAL_JOBS: accepted.jsonl lists every job it accepted, and a job is
# done on the second time its status is asked.
def jobs():
    return Path(os.environ["EXTERNAL_JOBS"])


def submit(key, rows):
    """Start a job and return its id. Calling it twice starts two jobs."""
    job = uuid.uuid4().hex
    (jobs() / f"{job}.json").write_text(json.dumps({"rows": rows, "polls": 0}))
    with (jobs() / "accepted.jsonl").open("a") as accepted:
        accepted.write(json.dumps({"job": job, "key": key}) + "\n")
    return job


def lookup(key):
    """The id of the job accepted under key, or None."""
    accepted = jobs() / "accepted.jsonl"
    lines = accepted.read_text().splitlines() if accepted.exists() else []
    found = [entry["job"] for entry in map(json.loads, lines) if entry["key"] == key]
    return found[0] if found else None


def result(job):
    """The job's result once it is done, else None."""
    path = jobs() / f"{job}.json"
    state = json.loads(path.read_text())
    state["polls"] += 1
    path.write_text(json.dumps(state))
    return sorted(state["rows"]) if state["polls"] >= 2 else None


# The flow: extract, then the remote job, then a consumer of its result.
@task
def extract():
    return [3, 1, 2]


@task(inputs={"rows": "extract"}, deferral="checkpoint_v1", loss_policy="retry_safe")
def transform(rows, *, checkpoint):
    if checkpoint is None:
        # 1. Name the job, commit the name, and touch nothing remote yet.
        context = run_context()
        key = f"{context.run}.{context.task}"
        return defer(delay_ms=1, checkpoint=json.dumps({"key": key}).encode())
    state = json.loads(checkpoint)
    if "job" not in state:
        # 2. Submit under the key, unless an earlier dispatch already did.
        job = lookup(state["key"]) or submit(state["key"], rows)
        state["job"] = job
        return defer(delay_ms=POLL_MS, checkpoint=json.dumps(state).encode())
    # 3. Poll until the job is done.
    done = result(state["job"])
    if done is None:
        return defer(delay_ms=POLL_MS, checkpoint=checkpoint)
    return done


@task(inputs={"rows": "transform"})
def publish(rows):
    return {"published": len(rows)}


# A lost first dispatch is held: nothing says it did not reach the remote
# system. The same lookup decides it.
@recovery(flow="nightly", task="transform", reason="prior_dispatch_unresolved")
def lost_start(hold):
    key = f"{hold.run}.{hold.task}"
    job = lookup(key)
    if job is None:
        return Recovery.established_non_start(
            "the remote system has no job under the key", evidence=f"lookup {key}: none")
    return Recovery.no_action(f"job {job} exists under {key}; an operator decides")
