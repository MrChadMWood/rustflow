"""Browse an execution-engine (v2) deployment's static export with RustFlow stopped.

Usage: PLAYWRIGHT_PYTHON -B tests/browser/views/engine_export.py INSTALLED_FLOW
           --evidence DIR [--postgres]

(``PLAYWRIGHT_CHROMIUM_EXECUTABLE`` selects Chromium; ``RUSTFLOW_AXE`` may
name axe.min.js when web/app/node_modules is not installed.)

The installed wheel runs one Python DAG twice on the execution engine
(``rflow run --slots``) on a fresh SQLite database, or with ``--postgres`` on
the fresh database named by ``RUSTFLOW_POSTGRES_DSN``. The first run has a
DATA chain, a task retried once, a failed task, its upstream-failed
dependant and a tolerant cleanup; the second succeeds. Then, through the
shared v2 reader only:

- ``rflow catalog export-engine`` seals both runs into the existing
  rustflow.read/2 static generation (the web app as its index.html);
- ``rflow history export-engine`` writes every accepted outcome to Parquet
  batches from ``event_outbox`` and a second call finds nothing pending;
- ``rflow catalog openlineage-engine`` writes the runs as OpenLineage 2-0-2
  run events of the jobs ``dag`` and ``dag.TASK``, byte-identical when
  replayed;
- ``rflow inspect --run-id --attempts`` reads one run with every attempt.

With the source database renamed away, Chromium on a plain static GET
server (web/app/tests/browser_test.py) lists the runs with their exported
statuses, opens the failed run's timeline and an attempt, follows the
verified DATA lineage edge, finds the run by search and passes axe in both
themes, with no console error, CSP violation, failed or non-GET request.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "web" / "app" / "tests"))
import browser_test  # noqa: E402

DAG = """\
from pathlib import Path
from rflow.local import RetryTask, task


@task
def extract():
    return 3


@task(inputs={"rows": "extract"})
def clean(rows):
    return rows + 1


@task(retry={"max_retries": 1, "delay_ms": 10})
def audit():
    marker = Path("audit.retried")
    if not marker.exists():
        marker.write_text("once")
        raise RetryTask()
    return True


@task(inputs={"rows": "clean"}, after=["audit"])
def report(rows):
    raise ValueError("report rejected the rows")


@task(after=["report"])
def notify():
    return None


@task(after=["report"], trigger_rule="all_done")
def cleanup():
    return None
"""

FIRST = {
    "audit": "succeeded",
    "clean": "succeeded",
    "cleanup": "succeeded",
    "extract": "succeeded",
    "notify": "upstream_failed",
    "report": "failed",
}


def flow(installed, env, cwd, *args, code=0):
    result = subprocess.run(
        [installed, *map(str, args)], cwd=cwd, env=env, capture_output=True, timeout=180,
    )
    assert result.returncode == code, (args, result.returncode, result.stdout[-2000:], result.stderr[-2000:])
    return result.stdout


def backend(args, db):
    return ["--postgres"] if args.postgres else ["--db", db]


def build(args, work, evidence):
    installed = Path(args.flow).resolve()
    env = {
        "PATH": os.pathsep.join((str(installed.parent), os.defpath)),
        "HOME": str(work),
        "LANG": "C.UTF-8",
    }
    if args.postgres:
        env["RUSTFLOW_POSTGRES_DSN"] = os.environ["RUSTFLOW_POSTGRES_DSN"]
    project = work / "project"
    project.mkdir()
    (project / "dag.py").write_text(DAG)
    db = work / "engine.db"
    source = backend(args, db)
    # A failed run exits 1 with its report; the second run succeeds.
    first = json.loads(flow(installed, env, project, "run", "dag.py", *source, "--slots", "2",
                            "--run-id", "etl", code=1))
    assert first["state"] == "failed", first
    assert {t: v["state"] for t, v in first["tasks"].items()} == FIRST, first["tasks"]
    second = json.loads(flow(installed, env, project, "run", "dag.py", *source, "--slots", "2",
                             "--run-id", "nightly", code=1))
    assert second["tasks"]["audit"]["state"] == "succeeded", second

    export = work / "export"
    export.mkdir()
    published = json.loads(flow(installed, env, work, "catalog", "export-engine", export, *source))
    (evidence / "export-reply.json").write_text(json.dumps(published, indent=1) + "\n")

    archive = work / "history"
    archive.mkdir()
    history = json.loads(flow(installed, env, work, "history", "export-engine", archive, *source,
                              "--limit", "4"))
    again = json.loads(flow(installed, env, work, "history", "export-engine", archive, *source))
    assert history["pending"] == 0 and again == {**history, "batches": []}, (history, again)
    # Two runs: 5 accepted outcomes each (audit's retried attempt is no
    # outcome; notify never ran), in batches of at most four.
    manifests = sorted(archive.rglob("*.json"))
    assert len(history["batches"]) == 3 and manifests, (history, manifests)
    (evidence / "history-export.json").write_text(json.dumps(history, indent=1) + "\n")

    lineage = flow(installed, env, work, "catalog", "openlineage-engine", *source, "--run-id", "etl")
    assert lineage == flow(installed, env, work, "catalog", "openlineage-engine", *source,
                           "--run-id", "etl"), "replay differs"
    events = json.loads(lineage)["events"]
    # Jobs are named by the DAG (the plan's module `dag`), not by the run.
    kinds = sorted((e["job"]["name"], e["eventType"]) for e in events)
    assert ("dag", "START") in kinds and ("dag", "FAIL") in kinds, kinds
    assert ("dag.audit", "FAIL") in kinds and ("dag.audit", "COMPLETE") in kinds, kinds
    assert ("dag.report", "FAIL") in kinds and ("dag.notify", "START") not in kinds, kinds
    (evidence / "openlineage-etl.json").write_text(lineage.decode())

    inspected = json.loads(flow(installed, env, work, "inspect", "--run-id", "etl", "--attempts",
                                *source))
    states = {i["task"]: i["state"] for i in inspected["invocations"]}
    assert states == FIRST, states
    audit = next(i for i in inspected["invocations"] if i["task"] == "audit")
    assert [a["state"] for a in audit["attempts"]] == ["failed", "succeeded"], audit
    (evidence / "inspect-etl.json").write_text(json.dumps(inspected, indent=1) + "\n")

    if not args.postgres:
        # RustFlow stopped and the source gone: only the export remains.
        db.rename(work / "engine.db.disabled")
    return export


def browse(export, evidence, label):
    root = json.loads((export / "catalog-v1.json").read_text())["data"]
    runs = browser_test.body(export, root["collections"]["runs"]["first"])["data"]
    assert {r["id"]: r["status"] for r in runs} == {"etl": "failed", "nightly": "failed"}, runs
    report = {"label": label, "generation": root["id"], "runs": len(runs)}
    with browser_test.server(export) as (base, seen), sync_playwright() as pw:
        s = browser_test.Session(pw, base, seen, evidence, label)
        p = s.page
        s.goto()
        browser_test.wait_ready(p, "Overview")
        s.shot("overview")
        p.goto(base + "#/runs")
        browser_test.wait_ready(p, "Runs")
        rows = p.locator(".vbody .vrow")
        expect(rows).to_have_count(2)
        expect(rows.filter(has_text="etl").first).to_contain_text("Failed")
        s.shot("runs")
        rows.filter(has_text="etl").locator("a.link.mono").first.click()
        browser_test.wait_ready(p, "etl")
        expect(p.get_by_role("heading", name="Timeline")).to_be_visible()
        p.locator(".gantt button.bar, main table button.link-btn").first.click()
        expect(p.locator(".attempt h3")).to_be_visible()
        s.shot("run")
        # The retried task shows both attempts; the failure keeps its class.
        bars = p.locator(".gantt button.bar")
        if bars.count():
            labels = [bars.nth(i).get_attribute("aria-label") or "" for i in range(bars.count())]
            assert sum(label.startswith("audit attempt") for label in labels) == 2, labels
            report["timeline"] = labels
        p.get_by_role("button", name="By worker").click()
        s.shot("run-by-worker")
        p.goto(base + "#/lineage")
        browser_test.wait_ready(p, "Lineage")
        p.wait_for_selector("g.node", timeout=20000)
        p.locator("g.node .hit").first.focus()
        p.keyboard.press("Enter")
        expect(p.locator("aside.inspector h3")).to_be_visible()
        s.shot("lineage")
        p.goto(base + "#/export")
        browser_test.wait_ready(p, "Export")
        expect(p.get_by_text(root["id"])).to_be_visible()
        report["search_s"] = browser_test.search(p, "nightly", "nightly")
        browser_test.wait_ready(p)
        s.check_clean()
        report["requests"] = len(s.requests)
        report["screenshots"] = s.shots
        s.close()
        hashes = ["#/", "#/runs", "#/export"]
        out, serious = browser_test.axe(pw, base, evidence, label, hashes)
        dark, serious_dark = browser_test.axe(pw, base, evidence, label, hashes, theme="dark")
        out.update(dark)
        serious.update(serious_dark)
        report["axe"] = {h: [f"{v['id']}({v['impact']})" for v in vs] for h, vs in out.items()}
        assert not serious, f"serious axe violations: {serious}"
    return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("flow", help="installed rflow executable")
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--postgres", action="store_true")
    args = parser.parse_args()
    label = "engine-postgres" if args.postgres else "engine-sqlite"
    evidence = args.evidence / label
    evidence.mkdir(parents=True, exist_ok=True)
    if os.environ.get("RUSTFLOW_AXE"):
        # axe-core from another install when web/app/node_modules is absent.
        browser_test.AXE = Path(os.environ["RUSTFLOW_AXE"])
    assert browser_test.AXE.is_file(), f"install axe-core first: missing {browser_test.AXE}"
    for name in browser_test.APP_FILES:
        assert (browser_test.DIST / name).is_file(), f"build the app first: missing dist/{name}"
    work = Path(tempfile.mkdtemp(prefix="s8-", dir=os.environ.get("TMPDIR", "/tmp")))
    try:
        export = build(args, work, evidence)
        report = browse(export, evidence, label)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    (evidence / "browser.json").write_text(json.dumps(report, indent=1) + "\n")
    print(json.dumps(report, indent=1))
    print("PASS", label)


if __name__ == "__main__":
    main()
