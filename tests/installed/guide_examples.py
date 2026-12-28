"""Run the guides' documented commands against an exact installed wheel.

The sibling of `tutorial_examples.py` for the Guides tab. The `compare` and
`why` journeys extract the single-file `orders.py` that `docs/compare.md` (its
RustFlow tab) and `docs/get-started/why.md` show inline, require it to equal
the first tutorial's file, and run it with `python orders.py` and the `rflow`
command their prose names. A fresh venv installs only the wheel. The workflow files come from `examples/guides/`,
which the guides include, and every command this journey runs as a reader
would must appear verbatim in a shell block of its guide (a line continued
with a backslash counts as one command). Every documented command must run
unless `EXPECTED_UNRUN` names it with a reason. The test checks the exit
status, the task states and the JSON each page shows.

Some steps set up what a reader does by other means, such as killing a
runner to produce a held task, or writing a full file around a fragment the
page shows. Those steps run directly and are not documented commands.
"""

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
from pathlib import Path

from tutorial_examples import install, page_blocks, page_files, require

ROOT = Path(__file__).resolve().parents[2]
EXAMPLES = ROOT / "examples/guides"
GUIDES = ROOT / "docs/runbooks"
COMPARE = ROOT / "docs/compare.md"
WHY = ROOT / "docs/get-started/why.md"
FIRST_WORKFLOW = ROOT / "examples/tutorials/first-workflow"
# Documented commands this journey does not run, by page, with the reason.
EXPECTED_UNRUN = {
    "retry.md": {},
    "cancel.md": {
        line: "the project-target forms run in the engine_run_context journey"
        for line in (
            "rflow cancel transform --run-id orders-2026-12-25 --target prod",
            "rflow cancel --run-id orders-2026-12-25 --target prod    # the whole run",
        )
    },
    "held-task.md": {},
    "resume.md": {},
    "control-dag.md": {},
    "asset-roles.md": {
        line: "the earlier sections' fixtures run in the structural_columns journey"
        for line in (
            "rflow run tasks.py --db run.sqlite --run-id nightly",
            "rflow run tasks.py --yaml dag.yaml --db run.sqlite --run-id nightly",
            "rflow run tasks.py --yaml dag.yaml --assets assets.yaml --db run.sqlite --run-id nightly",
            "mkdir -m 700 catalog",
            'rflow catalog export-engine "$PWD/catalog" --db run.sqlite',
            "python -m http.server --bind 127.0.0.1 --directory catalog 8000",
        )
    },
    "rerun.md": {},
}
# Lines of a shell block that set a value the reader copies from a previous
# answer. The journey checks the name and sets the value it read.
ASSIGNMENT = re.compile(r"^([A-Z_]+)=")


def page_text(page):
    return (GUIDES / page).read_text(encoding="utf-8")


def shell_commands(page):
    """Every command of the page's ``sh`` blocks, continuations joined."""
    blocks = re.findall(r"^```sh\n(.*?)^```$", page_text(page), re.MULTILINE | re.DOTALL)
    commands = set()
    for block in blocks:
        current = ""
        for line in block.splitlines():
            stripped = line.strip()
            if not current and (not stripped or stripped.startswith("#")):
                continue
            if stripped.endswith("\\"):
                current += stripped[:-1].rstrip() + " "
                continue
            commands.add(current + stripped)
            current = ""
        require(not current, f"{page}: unfinished continuation: {current}")
    return commands


def json_blocks(page):
    """The page's ``json`` blocks, decoded."""
    blocks = re.findall(r"^```json\n(.*?)^```$", page_text(page), re.MULTILINE | re.DOTALL)
    return [json.loads(block) for block in blocks]


def documents(page, text):
    require(text in page_text(page), f"{page} does not show: {text}")


class Guide:
    def __init__(self, page, env):
        self.page = page
        self.documented = shell_commands(page)
        self.ran = set()
        self.env = env

    def _check(self, line):
        require(line in self.documented, f"{self.page} does not document: {line}")
        self.ran.add(line)

    def run(self, work, line, *, code=0):
        self._check(line)
        result = shell(work, self.env, line)
        require(
            result.returncode == code,
            f"{line}: expected exit {code}, got {result.returncode}\n"
            f"stdout: {result.stdout}\nstderr: {result.stderr}",
        )
        return result.stdout

    def start(self, work, line, *, session=False):
        """Start a documented command that the reader leaves running."""
        self._check(line)
        command = line.removesuffix("&").rstrip()
        return subprocess.Popen(
            ["bash", "-c", command], cwd=work, env=self.env, text=True,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=session,
        )

    def assign(self, name, value):
        """A documented ``NAME=...`` line; set NAME to the value read."""
        lines = [line for line in self.documented if line.startswith(f"{name}=")]
        require(len(lines) == 1, f"{self.page}: expected one {name}= line: {lines}")
        self.ran.add(lines[0])
        self.env[name] = str(value)

    def finish(self):
        """Every documented command ran, or is expected not to."""
        expected = EXPECTED_UNRUN[self.page].keys()
        require(not expected - self.documented,
                f"{self.page}: EXPECTED_UNRUN names undocumented commands: "
                f"{sorted(expected - self.documented)}")
        require(not expected & self.ran,
                f"{self.page}: EXPECTED_UNRUN names commands that ran: {sorted(expected & self.ran)}")
        unrun = self.documented - self.ran - expected
        require(not unrun, f"{self.page}: documented commands not run: {sorted(unrun)}")


def shell(work, env, line):
    return subprocess.run(["bash", "-c", line], cwd=work, env=env,
                          capture_output=True, text=True, check=False)


def flow(work, env, *args, code=0):
    """A setup or check command that the page does not show verbatim."""
    result = subprocess.run(["rflow", *args], cwd=work, env=env,
                            capture_output=True, text=True, check=False)
    require(
        code is None or result.returncode == code,
        f"flow {' '.join(args)}: expected exit {code}, got {result.returncode}\n"
        f"stdout: {result.stdout}\nstderr: {result.stderr}",
    )
    return result


def python(work, env, code, *, expect=0):
    result = subprocess.run(["python", "-c", textwrap.dedent(code)], cwd=work, env=env,
                            capture_output=True, text=True, check=False)
    require(result.returncode == expect,
            f"python: expected exit {expect}, got {result.returncode}: {result.stderr}")
    return result.stdout


def report(stdout):
    value = json.loads(stdout)
    require(value.get("version") == 1, f"unexpected report: {value}")
    return value


def states(value):
    """Each task's state; follow-up rules report ``status`` instead."""
    return {name: row.get("state", row.get("status")) for name, row in value["tasks"].items()}


def expect_states(value, expected):
    actual = states(value)
    require(actual == expected, f"expected task states {expected}, got {actual}")


def inspect(work, env, db="run.sqlite", *extra):
    return report(flow(work, env, "inspect", "--db", db, *extra).stdout)


def wait_for(what, predicate, owner=None):
    """Wait for `predicate` with no wall-clock deadline.

    The wait is bounded by `owner`, the process that must make it true, or,
    without one, by the clock that a timestamp predicate reads.
    """
    while not predicate():
        if owner is not None and owner.poll() is not None:
            if predicate():
                return
            raise AssertionError(f"{owner.args!r} exited ({owner.returncode}) before {what}")
        time.sleep(0.2)


def task_row(work, env, task, db="run.sqlite"):
    result = flow(work, env, "inspect", "--db", db, code=None)
    if result.returncode != 0:
        return {}
    return json.loads(result.stdout)["tasks"].get(task, {})


def task_state(work, env, task, db="run.sqlite"):
    row = task_row(work, env, task, db)
    return row.get("state", row.get("status"))


def now_ms():
    return time.time_ns() // 1_000_000


def attempts(work, env, task, db="run.sqlite"):
    """The task's recorded attempts in epoch order, read with `inspect --attempts`.

    Each has `epoch`, `claimed_at_ms` and `ended_at_ms`: instants the store
    recorded on the clock the product compares with a retry, wake or cutoff.
    When a slowed machine reaches a step after the instant it had to precede,
    this record, not the time the step returned, says which order occurred.
    """
    value = json.loads(flow(work, env, "inspect", "--attempts", "--db", db).stdout)
    if "invocations" in value:  # the execution engine's store
        rows = [attempt for row in value["invocations"] if row["task"] == task
                for attempt in row["attempts"]]
        claimed = "started_at_ms"
    else:  # a checkpoint store
        rows = [attempt for attempt in value["attempts"] if attempt["invocation"]["task"] == task]
        claimed = "claimed_at_ms"
    return sorted(({"epoch": row["epoch"], "claimed_at_ms": row[claimed],
                    "ended_at_ms": row["ended_at_ms"]} for row in rows),
                  key=lambda row: row["epoch"])


def verified_late(name, order):
    """Report a case that checked the product's outcome for the late order."""
    print(f"{name}: verified the late order: {order}", flush=True)


def wait_for_row(what, work, env, task, state, owner):
    """The task's inspected row once it reaches `state`, while `owner` runs."""
    rows = []
    wait_for(what, lambda: rows.append(task_row(work, env, task)) or
             rows[-1].get("state") == state, owner)
    return rows[-1]


def finished(process, code):
    out, err = process.communicate()
    require(code is None or process.returncode == code,
            f"background command: expected exit {code}, got {process.returncode}\n{out}\n{err}")
    return out


def copy(name, work, *files):
    for file in files:
        shutil.copyfile(EXAMPLES / name / file, work / file)


def new_dir(root, name):
    path = root / name
    path.mkdir()
    return path


def without(row, *keys):
    return {key: value for key, value in row.items() if key not in keys}


# --- Retry failed tasks ---------------------------------------------------


RETRY_DELAY_MS = 5000  # examples/guides/retry/dag.py


def retried_without_ready(work, env, finish):
    """Check the retry guide's late order: its retry ran before `ready` existed.

    The retry is claimed no earlier than its delay after the first failure,
    and fails finally, as when the reader never makes `ready`.
    """
    first, second = attempts(work, env, "finish")
    # The delay counts from the failure, an instant inside the first
    # attempt, which can precede that attempt's recorded end.
    require(second["claimed_at_ms"] >= first["claimed_at_ms"] + RETRY_DELAY_MS,
            f"the retry ran before it was due: {first} {second}")
    require((finish["state"], finish.get("failure"), finish["attempts"], finish["retries_used"])
            == ("failed", "retryable", 2, 1), f"exhausted: {finish}")
    return second


def never_started(row):
    """A task whose cutoff passed before any claim fails without an attempt."""
    require((row["state"], row.get("failure"), row["attempts"]) == ("failed", "deadline", 0),
            f"{row}")


def retry(root, env):
    page = Guide("retry.md", env)
    shown_success, shown_waiting = json_blocks("retry.md")

    # The reader makes `ready` while the retry waits. A slowed machine may
    # touch it only once the retry is due; the retry may then run first and
    # fail, which its recorded claim shows.
    work = new_dir(root, "retry")
    copy("retry", work, "dag.py")
    run = page.start(work, "rflow run dag.py --db run.sqlite")
    try:
        waiting = wait_for_row("the first retry wait", work, env, "finish", "retry_wait", run)
        touching = now_ms()
        page.run(work, "touch ready")
        touched = now_ms()
    finally:
        value = report(finished(run, None))
    require(value["tasks"]["flag"].get("value") is False, f"flag: {value}")
    finish = value["tasks"]["finish"]
    if run.returncode == 0:
        require(finish == shown_success, f"finish: {finish}")
        _, second = attempts(work, env, "finish")
        require(second["claimed_at_ms"] >= waiting["eligible_at_ms"], f"early retry: {second}")
        require(second["ended_at_ms"] >= touching, f"the retry ended before `ready`: {second}")
    else:
        require(run.returncode == 1 and touched >= waiting["eligible_at_ms"],
                f"the retry failed although `ready` preceded it: {run.returncode} {finish}")
        second = retried_without_ready(work, env, finish)
        require(second["claimed_at_ms"] <= touched, f"the retry missed `ready`: {second}")
        verified_late("retry", f"`touch ready` returned {touched - waiting['eligible_at_ms']} ms "
                      "after the retry was due, which ran first")
    value = report(page.run(work, "rflow inspect --db run.sqlite"))
    require(value["tasks"]["finish"] == finish, f"inspect: {value}")

    # The retry raises again: a final failure, exit 1. This is the late order
    # above, forced: the retry runs without `ready`.
    work = new_dir(root, "retry-exhausted")
    copy("retry", work, "dag.py")
    value = report(flow(work, env, "run", "dag.py", "--db", "run.sqlite", code=1).stdout)
    retried_without_ready(work, env, value["tasks"]["finish"])
    (work / "ready").touch()
    value = report(flow(work, env, "resume", "dag.py", "--db", "run.sqlite", code=1).stdout)
    retried_without_ready(work, env, value["tasks"]["finish"])

    call = 'rflow.local.run("dag.py", db="run.sqlite")'
    documents("retry.md", call)
    work = new_dir(root, "retry-python")
    copy("retry", work, "dag.py")
    python(work, env, f"""
        import rflow.local
        try:
            {call}
        except rflow.local.LocalRunIncomplete as error:
            assert error.report["tasks"]["finish"]["state"] == "failed", error.report
        else:
            raise AssertionError("a final failure must raise LocalRunIncomplete")
    """)
    (work / "ready").touch()
    (work / "run.sqlite").unlink()
    python(work, env, f"""
        import rflow.local
        report = {call}
        assert report["tasks"]["finish"]["value"] == 42, report
    """)

    # The runner stops (Ctrl-C) while the retry waits; resume runs it. A
    # slowed runner may still be open when the retry is due and run it
    # itself, without `ready`: the record shows whether it claimed it.
    work = new_dir(root, "retry-stopped")
    copy("retry", work, "dag.py")
    # A reader's terminal delivers Ctrl-C to a runner with the default
    # disposition; a launcher that runs this journey in the background
    # (`cmd &` in a script) passes SIGINT on as ignored.
    run = subprocess.Popen(["rflow", "run", "dag.py", "--db", "run.sqlite"], cwd=work,
                           env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                           start_new_session=True,
                           preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL))
    try:
        waiting = wait_for_row("the retry wait", work, env, "finish", "retry_wait", run)
        os.killpg(run.pid, signal.SIGINT)
    finally:
        run.communicate()
    require(run.returncode != 0, "an interrupted run must not exit 0")
    finish = inspect(work, env)["tasks"]["finish"]
    (work / "ready").touch()
    if len(attempts(work, env, "finish")) == 1:
        require(finish.keys() == shown_waiting.keys(), f"waiting row: {finish}")
        require(without(finish, "eligible_at_ms") == without(shown_waiting, "eligible_at_ms"),
                f"waiting row: {finish}")
        value = report(page.run(work, "rflow resume dag.py --db run.sqlite"))
        require(value["tasks"]["finish"] == shown_success, f"resumed: {value}")
        _, second = attempts(work, env, "finish")
        require(second["claimed_at_ms"] >= finish["eligible_at_ms"], "resume ran the retry early")
    else:
        retried_without_ready(work, env, finish)
        value = report(page.run(work, "rflow resume dag.py --db run.sqlite", code=1))
        require(value["tasks"]["finish"] == finish, f"a final failure was resumed: {value}")
        verified_late("retry-stopped", "the runner ran the retry before it stopped")

    # Three doubling retries, then a final failure.
    documents("retry.md", '@task(retry={"delay_ms": 250, "max_retries": 3, "backoff": "exponential"})')
    work = new_dir(root, "retry-multi")
    (work / "dag.py").write_text(textwrap.dedent("""\
        from rflow.local import RetryTask, task


        @task(retry={"delay_ms": 250, "max_retries": 3, "backoff": "exponential"})
        def load():
            raise RetryTask()
    """))
    started = time.monotonic()
    load = report(flow(work, env, "run", "dag.py", "--db", "run.sqlite", code=1).stdout)
    load = load["tasks"]["load"]
    require((load["state"], load["attempts"], load["retries_used"]) == ("failed", 4, 3), f"{load}")
    require(time.monotonic() - started >= 1.75, "the doubling delays were not waited out")

    # Deadlines: a future cutoff runs; a past cutoff never starts; a running
    # body is stopped at the cutoff; a cutoff that passes with no runner is
    # recorded by the next resume.
    documents("retry.md", "@task(deadline_at_ms=1_800_000_000_000)")
    # A slowed machine may claim `slow` only after its cutoff, which then
    # fails it as it fails `late`: the attempt count records which occurred.
    work = new_dir(root, "retry-deadline")
    soon = int(time.time() * 1000) + 3000
    (work / "dag.py").write_text(textwrap.dedent(f"""\
        import time

        from rflow.local import task


        @task(deadline_at_ms=1_800_000_000_000)
        def finish():
            return 42


        @task(deadline_at_ms=1_000_000_000_000)
        def late():
            return 1


        @task(inputs={{"value": "late"}})
        def after_late(value):
            return value


        @task(deadline_at_ms={soon})
        def slow():
            time.sleep(10)
            return 1
    """))
    value = report(flow(work, env, "run", "dag.py", "--db", "run.sqlite", "--workers", "2",
                        code=1).stdout)
    expect_states(value, {"finish": "succeeded", "late": "failed",
                          "after_late": "upstream_failed", "slow": "failed"})
    never_started(value["tasks"]["late"])
    slow = value["tasks"]["slow"]
    if slow["attempts"] == 0:
        never_started(slow)
        require(now_ms() >= soon, f"slow failed before its cutoff: {slow}")
        verified_late("retry-deadline", f"slow was not claimed before its cutoff {soon}")
    else:
        require(slow["failure"] == "deadline" and slow["attempts"] == 1, f"{value}")
        [claim] = attempts(work, env, "slow")
        require(claim["claimed_at_ms"] < soon, f"slow claimed after its cutoff: {claim}")

    work = new_dir(root, "retry-deadline-passive")
    soon = int(time.time() * 1000) + 2000
    (work / "dag.py").write_text(textwrap.dedent(f"""\
        from rflow.local import task


        @task
        def a_first():
            return 1


        @task(deadline_at_ms={soon})
        def later():
            return 2
    """))
    flow(work, env, "run", "dag.py", "--db", "run.sqlite", "--max-attempts", "1", code=1)
    wait_for("the cutoff", lambda: time.time() * 1000 > soon + 200)
    require(inspect(work, env)["tasks"]["later"]["state"] == "ready", "inspect must stay passive")
    value = report(flow(work, env, "resume", "dag.py", "--db", "run.sqlite", code=1).stdout)
    require(value["tasks"]["later"].get("failure") == "deadline", f"{value}")
    page.finish()


# --- Cancel work ----------------------------------------------------------


def cancel(root, env):
    page = Guide("cancel.md", env)
    shown_task, shown_run = json_blocks("cancel.md")

    work = new_dir(root, "cancel")
    copy("cancel", work, "dag.py")
    run = page.start(work, "rflow run dag.py --db run.sqlite")
    wait_for("extract to run", lambda: task_state(work, env, "extract") == "running", run)
    expect_states(report(page.run(work, "rflow inspect --db run.sqlite")),
                  {"extract": "running", "transform": "waiting", "load": "waiting"})
    answer = json.loads(page.run(work, "rflow cancel transform --db run.sqlite"))
    require(answer.keys() == shown_task.keys(), f"cancel answer: {answer}")
    require(without(answer, "run") == without(shown_task, "run"), f"cancel answer: {answer}")
    finished(run, 1)
    value = inspect(work, env)
    expect_states(value, {"extract": "succeeded", "transform": "cancelled",
                          "load": "upstream_failed"})
    again = json.loads(flow(work, env, "cancel", "transform", "--db", "run.sqlite").stdout)
    require(again == answer, f"repeat cancel: {again}")
    call = 'rflow.local.cancel("transform", db="run.sqlite")'
    documents("cancel.md", call)
    require(json.loads(python(work, env, f"import json, rflow.local; print(json.dumps({call}))"))
            == answer, "Python cancel")
    unknown = json.loads(flow(work, env, "cancel", "nosuch", "--db", "run.sqlite", code=1).stdout)
    require((unknown["found"], unknown["outcome"]) == (False, "not_found"), f"{unknown}")
    flow(work, env, "cancel", "transform", "--db", "missing.sqlite", code=2)
    require(not (work / "missing.sqlite").exists(), "cancel created a database")

    # A running task is held.
    work = new_dir(root, "cancel-running")
    copy("cancel", work, "dag.py")
    run = subprocess.Popen(["rflow", "run", "dag.py", "--db", "run.sqlite"], cwd=work, env=env,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    wait_for("extract to run", lambda: task_state(work, env, "extract") == "running", run)
    answer = json.loads(flow(work, env, "cancel", "extract", "--db", "run.sqlite").stdout)
    require(answer["outcome"] == "held_for_recovery", f"{answer}")
    finished(run, 1)
    expect_states(inspect(work, env), {"extract": "held", "transform": "waiting",
                                       "load": "waiting"})

    # The whole run, after one task finished.
    work = new_dir(root, "cancel-run")
    copy("cancel", work, "dag.py")
    flow(work, env, "run", "dag.py", "--db", "run.sqlite", "--max-attempts", "1", code=1)
    answer = json.loads(page.run(work, "rflow cancel --run --db run.sqlite"))
    require(without(answer, "run") == without(shown_run, "run"), f"run cancel: {answer}")
    require(inspect(work, env)["cancel_requested"] is True, "inspect cancel_requested")
    again = json.loads(flow(work, env, "cancel", "--run", "--db", "run.sqlite").stdout)
    require(again == answer, f"repeat run cancel: {again}")

    call = 'rflow.local.cancel_run(db="run.sqlite")'
    documents("cancel.md", call)
    work = new_dir(root, "cancel-run-python")
    copy("cancel", work, "dag.py")
    flow(work, env, "run", "dag.py", "--db", "run.sqlite", "--slots", "0")
    answer = json.loads(python(work, env, f"import json, rflow.local; print(json.dumps({call}))"))
    require(answer["outcome"] == "cancelled", f"{answer}")

    work = new_dir(root, "cancel-run-running")
    copy("cancel", work, "dag.py")
    run = subprocess.Popen(["rflow", "run", "dag.py", "--db", "run.sqlite"], cwd=work, env=env,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    wait_for("extract to run", lambda: task_state(work, env, "extract") == "running", run)
    answer = json.loads(flow(work, env, "cancel", "--run", "--db", "run.sqlite").stdout)
    require(answer["outcome"] == "unresolved"
            and answer["tasks"]["extract"] == "held_for_recovery", f"{answer}")
    finished(run, 1)
    page.finish()


# --- Resolve a held task --------------------------------------------------

ONCE = 'once={"asset": "warehouse:orders", "partition": "2026-12-20"},'
RETRY_SAFE = '@task(inputs={"value": "extract"}, loss_policy="retry_safe")'


def held_source(decorator):
    """The guide's dag.py with `load` declared as the page's fragment shows,
    and a marker so the journey knows the body started."""
    source = (EXAMPLES / "held-task/dag.py").read_text(encoding="utf-8")
    old = '@task(inputs={"value": "extract"})\ndef load(value):\n'
    require(old in source, "held-task/dag.py changed shape")
    return "from pathlib import Path\n" + source.replace(
        old, f'{decorator}\ndef load(value):\n    Path("load-started").touch()\n'
    )


def kill_runner(work, env, started):
    """Start a run and kill its runner, as a crash would, once `started()`."""
    run = subprocess.Popen(["rflow", "run", "dag.py", "--db", "run.sqlite"], cwd=work, env=env,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                           start_new_session=True)
    wait_for("load to start", started, run)
    os.killpg(run.pid, signal.SIGKILL)
    run.wait()


def held_task(root, env):
    page = Guide("held-task.md", env)
    shown_report, shown_list = json_blocks("held-task.md")

    # The runner is killed while load runs.
    work = new_dir(root, "held")
    copy("held-task", work, "dag.py")
    kill_runner(work, env, lambda: task_state(work, env, "load") == "running")
    expect_states(report(page.run(work, "rflow inspect --db run.sqlite")),
                  {"extract": "succeeded", "independent": "succeeded",
                   "load": "running", "report": "waiting"})
    value = report(page.run(work, "rflow resume dag.py --db run.sqlite", code=1))
    ignore = ("run", "revision", "created_at_ms")
    require(without(value, *ignore) == without(shown_report, *ignore), f"held report: {value}")
    listed = json.loads(page.run(work, "rflow recovery list --db run.sqlite"))
    require(len(listed["holds"]) == 1, f"{listed}")
    hold, shown = listed["holds"][0], shown_list["holds"][0]
    require(without(hold, "run", "opened_at_ms") == without(shown, "run", "opened_at_ms"),
            f"hold: {hold}")
    page.assign("RUN", hold["run"])
    page.assign("EPOCH", hold["epoch"])
    detail = json.loads(page.run(work, 'rflow recovery inspect --db run.sqlite --run "$RUN" --task load'))
    require(detail["found"] and detail["decides_invocation"], f"{detail}")

    repeat = ('rflow recovery resolve --db run.sqlite --run "$RUN" --task load --epoch "$EPOCH" '
              "--action authorise-repeat --risk possible_overlap_and_duplicate_effects "
              '--actor alice --explanation "Checked the target table: the first load wrote nothing."')
    first = json.loads(page.run(work, repeat))
    require(not first["replayed"] and first["after"]["hold"]["state"] == "closed", f"{first}")
    value = report(page.run(work, "rflow resume dag.py --db run.sqlite"))
    expect_states(value, dict.fromkeys(("extract", "independent", "load", "report"), "succeeded"))
    require(value["tasks"]["report"]["value"] == 43, f"{value}")
    again = json.loads(page.run(work, repeat))
    require(again["replayed"] and again["resolution"] == first["resolution"], f"{again}")
    abandon = ('rflow recovery resolve --db run.sqlite --run "$RUN" --task load --epoch "$EPOCH" '
               '--action abandon --actor alice --explanation "The report no longer needs this load."')
    refused = shell(work, env, abandon)
    require(refused.returncode == 2 and "ENGINE_RESOLUTION_REFUSED" in refused.stderr,
            f"a second decision must be refused: {refused}")

    # A cancelled running task: not repeatable; abandon it.
    work = new_dir(root, "held-cancelled")
    copy("held-task", work, "dag.py")
    run = subprocess.Popen(["rflow", "run", "dag.py", "--db", "run.sqlite"], cwd=work, env=env,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    wait_for("load to run", lambda: task_state(work, env, "load") == "running", run)
    flow(work, env, "cancel", "load", "--db", "run.sqlite")
    finished(run, 1)
    hold = json.loads(flow(work, env, "recovery", "list", "--db", "run.sqlite").stdout)["holds"][0]
    require(hold["reason"] == "cancelled_after_admission", f"{hold}")
    env_held = dict(env, RUN=hold["run"], EPOCH=str(hold["epoch"]))
    refused = shell(work, env_held, repeat)
    require(refused.returncode == 2, f"a cancelled hold must not be repeated: {refused}")
    page.env = env_held
    page.run(work, abandon)
    page.env = env
    value = report(page.run(work, "rflow resume dag.py --db run.sqlite", code=1))
    expect_states(value, {"extract": "succeeded", "independent": "succeeded",
                          "load": "cancelled", "report": "upstream_failed"})

    # A task process that exits without a result fails; it is not held.
    work = new_dir(root, "held-child-exit")
    (work / "dag.py").write_text(
        held_source('@task(inputs={"value": "extract"})').replace(
            'Path("load-started").touch()\n', 'Path("load-started").touch()\n    os._exit(9)\n'
        ).replace("import time\n", "import os\nimport time\n")
    )
    value = report(flow(work, env, "run", "dag.py", "--db", "run.sqlite", code=1).stdout)
    require(value["tasks"]["load"].get("failure") == "child_protocol"
            and value["tasks"]["report"]["state"] == "upstream_failed", f"{value}")
    # With an artifact store the same exit fails the same way.
    (work / "cas").mkdir(mode=0o700)
    value = report(flow(work, env, "run", "dag.py", "--db", "cas.sqlite", "--artifact-root",
                        str(work / "cas"), code=1).stdout)
    require(value["tasks"]["load"].get("failure") == "child_protocol"
            and value["tasks"]["report"]["state"] == "upstream_failed", f"{value}")

    # loss_policy="retry_safe": the next resume runs the lost task again.
    documents("held-task.md", RETRY_SAFE)
    safe = new_dir(root, "held-retry-safe")
    (safe / "dag.py").write_text(held_source(RETRY_SAFE))
    kill_runner(safe, env, lambda: (safe / "load-started").exists())

    # once=: three runs, each held, each resolved with a different command.
    documents("held-task.md", ONCE)
    once = held_source(f'@task(\n    inputs={{"value": "extract"}},\n    {ONCE}\n)')
    dirs = {}
    for name in ("reconcile", "repeat", "release"):
        dirs[name] = new_dir(root, f"held-once-{name}")
        (dirs[name] / "dag.py").write_text(once)
        kill_runner(dirs[name], env, lambda d=dirs[name]: (d / "load-started").exists())

    (safe / "load-started").unlink()
    value = report(flow(safe, env, "resume", "dag.py", "--db", "run.sqlite").stdout)
    require(states(value)["report"] == "succeeded" and (safe / "load-started").exists(),
            f"retry_safe resume: {value}")

    for name, work in dirs.items():
        held = report(page.run(work, "rflow resume dag.py --db run.sqlite", code=1))
        require(states(held)["load"] == "held", f"{name}: {held}")
        page.assign("DB", work / "run.sqlite")
        page.env["DB"] = str(work / "run.sqlite")
        listed = json.loads(page.run(work, 'rflow recovery list "$DB" --limit 10 --json'))
        authority = json.loads(page.run(work, 'rflow recovery authority "$DB" --json'))["data"]
        hold = listed["data"]["holds"][0]
        page.assign("REVISION", hold["invocation"]["revision"])
        page.assign("ATTEMPT", hold["attempt"])
        page.assign("GENERATION", hold["generation"])
        page.assign("NAMESPACE", authority["namespace"])
        page.assign("INCARNATION", authority["incarnation"])
        decided = ('rflow recovery once-reconciliation "$DB" local-preview-v1 "$REVISION" '
                   "load --json")
        if name == "reconcile":
            line = ('rflow recovery reconcile-once "$DB" "$NAMESPACE" "$INCARNATION" '
                    'local-preview-v1 "$REVISION" load "$ATTEMPT" "$GENERATION" 42 '
                    "alice load-confirmed --json")
            first = page.run(work, line)
            value = report(page.run(work, "rflow resume dag.py --db run.sqlite"))
            require(states(value)["report"] == "succeeded"
                    and value["tasks"]["report"]["value"] == 43, f"{value}")
            record = json.loads(page.run(work, decided))
            require("reconcile_completed" in json.dumps(record), f"{record}")
            require(json.loads(page.run(work, line))["data"] == json.loads(first)["data"],
                    "repeating reconcile-once must return the same record")
        elif name == "repeat":
            (work / "load-started").unlink()
            page.run(work, 'rflow recovery repeat-once "$DB" "$NAMESPACE" "$INCARNATION" '
                     'local-preview-v1 "$REVISION" load "$ATTEMPT" "$GENERATION" '
                     'local-preview-repeat-v1 "$REVISION" load '
                     "alice rerun-load possible_overlap_and_duplicate_effects --json")
            value = report(page.run(work, "rflow resume dag.py --db run.sqlite"))
            require(value["tasks"]["load"]["value"] == 42 and (work / "load-started").exists(),
                    f"repeat: {value}")
            record = json.loads(page.run(work, decided))
            require("adopt_deliberate_repeat" in json.dumps(record), f"{record}")
        else:
            page.run(work, 'rflow recovery release-without-repeat "$DB" "$NAMESPACE" '
                     '"$INCARNATION" local-preview-v1 "$REVISION" load "$ATTEMPT" '
                     '"$GENERATION" alice not-needed --json')
            listed = json.loads(page.run(work, 'rflow recovery list "$DB" --limit 10 --json'))
            require(listed["data"]["holds"] == [], f"released: {listed}")
            value = report(flow(work, env, "resume", "dag.py", "--db", "run.sqlite",
                                code=1).stdout)
            require(states(value)["load"] == "held", f"released: {value}")
    page.finish()


# --- Resume a run ---------------------------------------------------------


POLL_DELAY_MS = 3000  # examples/guides/resume/poll.py


def continued(work, env, code, value):
    """Whether poll's continuation has run; if so, check its outcome.

    The continuation is claimed no earlier than its wake, the deferral's end
    plus its delay, and the command that ran it (exit `code`, report `value`)
    finishes the run with `downstream` 43.
    """
    tries = attempts(work, env, "poll", "poll.sqlite")
    if len(tries) == 1:
        return False
    first, second = tries
    # The wake is the delay after an instant inside the first attempt (the
    # body's defer call), so it can precede that attempt's recorded end.
    require(second["claimed_at_ms"] >= first["claimed_at_ms"] + POLL_DELAY_MS,
            f"the continuation ran before its wake: {tries}")
    require(code == 0 and value["tasks"]["poll"].get("value") == 42
            and value["tasks"]["downstream"].get("value") == 43, f"continued: {code} {value}")
    return True


def resume(root, env):
    page = Guide("resume.md", env)
    work = new_dir(root, "resume")
    copy("resume", work, "dag.py")
    page.run(work, "rflow run dag.py --db run.sqlite --max-attempts 1", code=1)
    value = inspect(work, env)
    require(value["tasks"]["extract"].get("value") == 21, f"{value}")
    expect_states(value, {"extract": "succeeded", "double": "ready", "unrelated": "ready"})
    value = report(page.run(work, "rflow resume dag.py --db run.sqlite"))
    expect_states(value, dict.fromkeys(("extract", "double", "unrelated"), "succeeded"))
    require(value["tasks"]["double"]["value"] == 42
            and value["tasks"]["extract"]["attempts"] == 1, f"{value}")
    require(report(page.run(work, "rflow inspect --db run.sqlite")) == value, "inspect")

    # A changed source is refused; a new run keeps the earlier one.
    with (work / "dag.py").open("a") as source:
        source.write("# changed\n")
    refused = flow(work, env, "resume", "dag.py", "--db", "run.sqlite", code=2)
    require("ENGINE_RESUME_MISMATCH" in refused.stderr, refused.stderr)
    flow(work, env, "run", "dag.py", "--db", "run.sqlite")
    runs = json.loads(flow(work, env, "runs", "list", "--db", "run.sqlite").stdout)["runs"]
    require(len(runs) == 2, f"runs: {runs}")
    # The source names the newer run; inspect needs --run-id.
    resumed = report(flow(work, env, "resume", "dag.py", "--db", "run.sqlite").stdout)
    # `runs list` orders runs by key, not by age.
    newer = max(runs, key=lambda run: run["created_at_ms"])
    require(resumed["run"] == newer["run"], f"resume chose {resumed['run']}: {runs}")
    refused = flow(work, env, "inspect", "--db", "run.sqlite", code=2)
    require("--run-id" in refused.stderr, refused.stderr)
    # Nothing is unfinished: another run starts a new run, and a plain resume
    # reports the newest one with nothing to do.
    third = report(flow(work, env, "run", "dag.py", "--db", "run.sqlite").stdout)
    require(third["run"] not in {run["run"] for run in runs}, f"run reused: {third}")
    idle = flow(work, env, "resume", "dag.py", "--db", "run.sqlite")
    require(report(idle.stdout) == third, f"resume chose {idle.stdout}")

    call = 'rflow.local.resume("dag.py", db="run.sqlite")'
    documents("resume.md", call)
    work = new_dir(root, "resume-python")
    copy("resume", work, "dag.py")
    flow(work, env, "run", "dag.py", "--db", "run.sqlite", "--max-attempts", "1", code=1)
    python(work, env, f"""
        import rflow.local
        report = {call}
        assert report["tasks"]["double"]["value"] == 42, report
    """)

    work = new_dir(root, "resume-yaml")
    (work / "tasks.py").write_text("def extract():\n    return 21\n\n\n"
                                   "def double(value):\n    return value * 2\n")
    (work / "dag.yaml").write_text(textwrap.dedent("""\
        schema_version: 1
        dag_id: example
        producers:
          extract:
            callable: tasks.extract
          double:
            callable: tasks.double
            inputs:
              value: {task: extract, output: result}
    """))
    flow(work, env, "run", "tasks.py", "--yaml", "dag.yaml", "--db", "run.sqlite",
         "--max-attempts", "1", code=1)
    value = report(page.run(work, "rflow resume tasks.py --yaml dag.yaml --db run.sqlite"))
    require(value["tasks"]["double"]["value"] == 42, f"{value}")
    with (work / "dag.yaml").open("a") as manifest:
        manifest.write("# comment\n")
    flow(work, env, "resume", "tasks.py", "--yaml", "dag.yaml", "--db", "run.sqlite", code=2)

    # A second worker joins a running run; both print the same report.
    work = new_dir(root, "resume-workers")
    (work / "dag.py").write_text(textwrap.dedent("""\
        import time

        from rflow.local import task


        @task
        def first():
            time.sleep(2)
            return 1


        @task
        def second():
            time.sleep(2)
            return 2


        @task
        def third():
            time.sleep(2)
            return 3
    """))
    run = page.start(work, "rflow run dag.py --db shared.sqlite --run-id nightly --workers 1 &")
    wait_for("the run", lambda: task_state(work, env, "first", "shared.sqlite") is not None
             or flow(work, env, "runs", "list", "--db", "shared.sqlite", code=None).returncode == 0
             and '"nightly"' in flow(work, env, "runs", "list", "--db", "shared.sqlite",
                                     code=None).stdout, run)
    joined = page.run(work, "rflow resume dag.py --db shared.sqlite --run-id nightly --workers 1")
    original = finished(run, 0)
    require(report(joined)["tasks"] == report(original)["tasks"], f"{joined}\n{original}")
    workers = {row["worker"] for row in json.loads(flow(
        work, env, "inspect", "--attempts", "--db", "shared.sqlite", "--run-id", "nightly"
    ).stdout)["invocations"] for row in row["attempts"]}
    require(len(workers) == 2, f"two workers must share the run: {workers}")
    again = report(flow(work, env, "resume", "dag.py", "--db", "shared.sqlite",
                        "--run-id", "nightly").stdout)
    require(again["tasks"] == report(original)["tasks"], "a settled resume starts nothing")

    # A task that waits on purpose. The run and the early resume return
    # before the wake unless a slowed machine keeps one open past it; that
    # command then runs the continuation itself, which its recorded claim
    # shows, and the later commands find the run settled.
    work = new_dir(root, "resume-poll")
    copy("resume", work, "poll.py")
    line = "rflow run poll.py --db poll.sqlite"
    page._check(line)
    ran = shell(work, env, line)
    value = report(ran.stdout)
    if continued(work, env, ran.returncode, value):
        verified_late("resume-poll", "the run was still open at the wake")
        settled = value["tasks"]
    else:
        require(ran.returncode == 1, f"rflow run: expected exit 1: {ran.stdout} {ran.stderr}")
        eligible = value["tasks"]["poll"].get("eligible_at_ms")
        require(states(value)["poll"] == "deferred" and eligible is not None, f"{value}")
        [deferred] = attempts(work, env, "poll", "poll.sqlite")
        # The body asks for the delay while its attempt is open: the wake is
        # POLL_DELAY_MS after an instant inside the attempt, not after its end.
        require(deferred["claimed_at_ms"] + POLL_DELAY_MS <= eligible
                <= deferred["ended_at_ms"] + POLL_DELAY_MS, f"{value} {deferred}")
        shown = report(page.run(work, "rflow inspect --db poll.sqlite"))["tasks"]["poll"]
        require(shown["eligible_at_ms"] == eligible, f"inspect: {shown}")
        resumed = flow(work, env, "resume", "poll.py", "--db", "poll.sqlite", code=None)
        value = report(resumed.stdout)
        if continued(work, env, resumed.returncode, value):
            verified_late("resume-poll", "the early resume was still open at the wake")
            settled = value["tasks"]
        else:
            require(resumed.returncode == 1 and states(value)["poll"] == "deferred",
                    f"early resume: {value}")
            wait_for("eligibility", lambda: time.time() * 1000 > eligible + 300)
            settled = None
    if settled is not None:
        value = report(page.run(work, "rflow inspect --db poll.sqlite"))
        require(value["tasks"] == settled, f"inspect: {value}")
    value = report(page.run(work, "rflow resume poll.py --db poll.sqlite"))
    require(value["tasks"]["downstream"]["value"] == 43, f"{value}")
    require(continued(work, env, 0, value), f"the resume did not run the continuation: {value}")

    # The late order above, forced: a held task keeps the run open past the
    # wake, so the run itself claims the continuation once it is due.
    work = new_dir(root, "resume-poll-open")
    copy("resume", work, "poll.py")
    with (work / "poll.py").open("a") as source:
        source.write(textwrap.dedent("""\


            @task
            def z_hold():
                from pathlib import Path
                from time import sleep

                while not Path("go").exists():
                    sleep(0.01)
        """))
    run = subprocess.Popen(["rflow", "run", "poll.py", "--db", "poll.sqlite"], cwd=work, env=env,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        rows = []
        wait_for("the deferral", lambda: rows.append(task_row(work, env, "poll", "poll.sqlite"))
                 or "eligible_at_ms" in rows[-1], run)
        wait_for("the wake", lambda: now_ms() > rows[-1]["eligible_at_ms"])
    finally:
        (work / "go").touch()
    value = report(finished(run, 0))
    require(continued(work, env, run.returncode, value), f"the open run left the wake: {value}")
    require(value["tasks"]["z_hold"]["status"] == "succeeded", f"{value}")
    page.finish()


# --- Control task order ---------------------------------------------------


def control_dag(root, env):
    page = Guide("control-dag.md", env)
    work = new_dir(root, "control-dag")
    copy("control-dag", work, "dag.py", "follow_up.py", "resource.py")
    page.run(work, "rflow list dag.py")
    json.loads(page.run(work, "rflow plan dag.py"))
    for call in ('rflow.local.list_tasks("dag.py")', 'rflow.local.plan("dag.py")'):
        documents("control-dag.md", call)
        python(work, env, f"import rflow.local; {call}")
    value = report(page.run(work, "rflow run dag.py --db run.sqlite --workers 2"))
    require(value["tasks"]["finish"]["value"] == 42, f"{value}")
    require(report(page.run(work, "rflow inspect --db run.sqlite")) == value, "inspect")

    # A failed predecessor; a changed file; a new run in the same database.
    source = (work / "dag.py").read_text()
    (work / "dag.py").write_text(source.replace("    return 41\n", '    raise ValueError("no")\n'))
    value = report(flow(work, env, "run", "dag.py", "--db", "failed.sqlite", code=1).stdout)
    expect_states(value, {"seed": "failed", "check_ready": "upstream_failed",
                          "add_one": "upstream_failed", "finish": "upstream_failed",
                          "independent": "succeeded"})
    (work / "dag.py").write_text(source.replace('@task(after=["seed"])\ndef check_ready',
                                                "@task\ndef check_ready"))
    flow(work, env, "resume", "dag.py", "--db", "run.sqlite", code=2)
    flow(work, env, "run", "dag.py", "--db", "run.sqlite")
    runs = json.loads(flow(work, env, "runs", "list", "--db", "run.sqlite").stdout)["runs"]
    require(len(runs) == 2, f"runs: {runs}")

    value = report(page.run(work, "rflow run follow_up.py --db follow-up.sqlite"))
    expect_states(value, {"load": "succeeded", "notify_loaded": "succeeded",
                          "notify_failed": "not_applicable"})
    value = report(page.run(work, "rflow run resource.py --db resource.sqlite"))
    require(value["tasks"]["count_rows"]["value"] == 2, f"{value}")
    page.finish()


# --- Rerun selected tasks -------------------------------------------------


def rerun(root, env):
    page = Guide("rerun.md", env)
    (shown,) = json_blocks("rerun.md")
    work = new_dir(root, "rerun")
    copy("rerun", work, "dag.py")
    value = report(page.run(work, "rflow run dag.py --db run.sqlite --run-id first", code=1))
    expect_states(value, {"A": "succeeded", "B": "failed", "C": "upstream_failed",
                          "D": "succeeded"})
    require(report(page.run(work, "rflow inspect --db run.sqlite --run-id first")) == value, "inspect")

    def actions(stdout):
        decision = json.loads(stdout)["decision"]
        return {row["task"]: (row["action"], row["reason"]) for row in decision["tasks"]}

    preview = page.run(work, "rflow rerun dag.py --parent first --from B --from C --db run.sqlite --dry-run")
    decision = json.loads(preview)
    require(actions(preview) == actions(json.dumps(shown))
            and decision["decision"]["counts"] == shown["decision"]["counts"], f"{decision}")
    refused = flow(work, env, "rerun", "dag.py", "--parent", "first", "--from", "C",
                   "--db", "run.sqlite", "--dry-run", code=2)
    require("RERUN_MISSING_PREREQUISITE" in refused.stderr, refused.stderr)
    for line, reason in (
        ("rflow rerun dag.py --parent first --from B --downstream --db run.sqlite --dry-run",
         {"B": "selected", "C": "downstream"}),
        ("rflow rerun dag.py --parent first --from C --upstream --db run.sqlite --dry-run",
         {"B": "upstream", "C": "selected"}),
    ):
        chosen = actions(page.run(work, line))
        require(chosen["A"] == ("bind", "reused")
                and {task: chosen[task] for task in "BC"}
                == {task: ("run", why) for task, why in reason.items()}, f"{line}: {chosen}")

    page.run(work, "touch fixed")
    line = "rflow rerun dag.py --parent first --from B --from C --run-id second --db run.sqlite"
    ran = json.loads(page.run(work, line))
    expect_states(ran["report"], dict.fromkeys("ABCD", "succeeded"))
    attempts = {task: row["attempts"] for task, row in ran["report"]["tasks"].items()}
    require(attempts == {"A": 0, "B": 1, "C": 1, "D": 0}, f"attempts: {attempts}")
    first = report(page.run(work, "rflow inspect --db run.sqlite --run-id first"))
    require(states(first)["B"] == "failed", "the original run must keep its failure")
    second = report(page.run(work, "rflow inspect --db run.sqlite --run-id second"))
    require(second["tasks"]["C"]["value"] == 3, f"{second}")
    again = json.loads(shell(work, env, line).stdout)
    require(again["replayed"] is True, f"repeat: {again}")
    flow(work, env, "rerun", "dag.py", "--parent", "first", "--from", "B",
         "--run-id", "second", "--db", "run.sqlite", code=2)
    resumed = report(page.run(work, "rflow resume dag.py --db run.sqlite --run-id second"))
    require(resumed["tasks"] == second["tasks"], f"{resumed}")

    # Any source change reruns every task.
    with (work / "dag.py").open("a") as source:
        source.write("# changed\n")
    changed = actions(flow(work, env, "rerun", "dag.py", "--parent", "first", "--from", "B",
                           "--db", "run.sqlite", "--dry-run").stdout)
    require(changed["A"] == ("run", "changed") and changed["D"] == ("run", "changed"),
            f"changed source: {changed}")

    # A run with an undecided task is refused.
    held = new_dir(root, "rerun-held")
    copy("held-task", held, "dag.py")
    run = subprocess.Popen(["rflow", "run", "dag.py", "--db", "run.sqlite", "--run-id", "first"],
                           cwd=held, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    wait_for("load to run", lambda: task_state(held, env, "load") == "running", run)
    flow(held, env, "cancel", "load", "--db", "run.sqlite")
    run.communicate()
    refused = flow(held, env, "rerun", "dag.py", "--parent", "first", "--from", "report",
                   "--upstream", "--db", "run.sqlite", "--dry-run", code=2)
    require("RERUN_UNCERTAIN" in refused.stderr, refused.stderr)

    # A run with an artifact store reruns with the same store.
    work = new_dir(root, "rerun-artifacts")
    copy("rerun", work, "dag.py")
    (work / "cas").mkdir(mode=0o700)
    flow(work, env, "run", "dag.py", "--db", "run.sqlite", "--run-id", "first",
         "--artifact-root", str(work / "cas"), code=1)
    (work / "fixed").touch()
    value = json.loads(page.run(work, 'rflow rerun dag.py --parent first --from B --from C '
                                      '--run-id second --db run.sqlite --artifact-root "$PWD/cas"'))
    require(value["report"]["tasks"]["C"]["value"] == 3, f"{value}")

    # --upstream selects the failed predecessor of the named task.
    work = new_dir(root, "rerun-artifacts-upstream")
    copy("rerun", work, "dag.py")
    (work / "cas").mkdir(mode=0o700)
    flow(work, env, "run", "dag.py", "--db", "run.sqlite", "--run-id", "first",
         "--artifact-root", str(work / "cas"), code=1)
    (work / "fixed").touch()
    value = json.loads(page.run(work, 'rflow rerun dag.py --parent first --from C --upstream '
                                      '--run-id second --db run.sqlite --artifact-root "$PWD/cas"'))
    decided = {row["task"]: row["action"] for row in value["decision"]["tasks"]}
    require(decided == {"A": "bind", "B": "run", "C": "run", "D": "bind"}
            and value["report"]["tasks"]["C"]["value"] == 3, f"{value}")
    page.finish()


def asset_roles(root, env):
    """One function bound to two assets, in Python and in YAML: each binding
    is its own task, and a role change of one asset reruns only its task."""
    page = Guide("asset-roles.md", env)
    values = {"customer_keys": 1, "product_keys": 2, "report": 3}

    def actions(stdout):
        rows = json.loads(stdout)["decision"]["tasks"]
        return {row["task"]: row["action"] for row in rows}

    expected = {"customer_keys": "bind", "product_keys": "run", "report": "run"}
    work = new_dir(root, "asset-roles-python")
    copy("asset-roles", work, "reuse.py")
    ran = report(page.run(work, "rflow run reuse.py --db reuse.sqlite --run-id reuse"))
    require({task: row["value"] for task, row in ran["tasks"].items()} == values, f"{ran}")
    bound = inspect(work, env, "reuse.sqlite", "--run-id", "reuse")["assets"]
    require({key: [row["task"] for row in entry["bound"]] for key, entry in bound.items()}
            == {"crm:customers": ["customer_keys"], "erp:products": ["product_keys"]}, f"{bound}")
    source = work / "reuse.py"
    source.write_text(source.read_text().replace('["sku", "region"]', '"sku"'))
    line = "rflow rerun reuse.py --parent reuse --from report --db reuse.sqlite --dry-run"
    chosen = actions(page.run(work, line))
    require(chosen == expected, f"python rerun: {chosen}")

    work = new_dir(root, "asset-roles-yaml")
    copy("asset-roles", work, "tasks.py", "reuse.yaml")
    ran = report(page.run(work, "rflow run tasks.py --yaml reuse.yaml --db reuse.sqlite --run-id reuse"))
    require({task: row["value"] for task, row in ran["tasks"].items()} == values, f"{ran}")
    # The roles are in the manifest: its edit changes only the bound task.
    manifest = work / "reuse.yaml"
    manifest.write_text(manifest.read_text().replace("[sku, region]", "[sku]"))
    line = "rflow rerun tasks.py --yaml reuse.yaml --parent reuse --from report --db reuse.sqlite --dry-run"
    chosen = actions(page.run(work, line))
    require(chosen == expected, f"YAML rerun: {chosen}")
    page.finish()


def single_file(root, env, name, path, tab=None):
    """The inline ``orders.py`` of a page, run as shown: ``python orders.py``
    prints the total, and the ``rflow run`` its prose names starts the same
    run from the shell and, repeated, finishes a stopped run from the saved
    rows after the CSV is gone."""
    files = page_files(path, tab)
    require(set(files) == {"orders.py"}, f"{path.name} files: {sorted(files)}")
    source = files["orders.py"]
    require(source == (FIRST_WORKFLOW / "orders.py").read_text(encoding="utf-8"),
            f"{path.name} shows a different orders.py than the first tutorial")
    shown = [text for info, text in page_blocks(path, tab) if info == "sh"]
    require(shown == ["python orders.py\n"], f"{path.name} commands: {shown}")
    prose = " ".join(path.read_text(encoding="utf-8").split())
    run_line = "rflow run orders.py --db orders.sqlite"
    require(f"`{run_line}`" in prose, f"{path.name} no longer shows {run_line}")

    def prepare(suffix, text=source):
        work = new_dir(root, f"{name}-{suffix}")
        (work / "orders.py").write_text(text, encoding="utf-8")
        shutil.copyfile(FIRST_WORKFLOW / "orders.csv", work / "orders.csv")
        return work

    def finished(value, what):
        expect_states(value, {"read_orders": "succeeded", "paid_total": "succeeded"})
        require(value["tasks"]["paid_total"]["value"] == 4000, f"{what}: {value}")

    def resume(work):
        """The repeated run the page's prose shows, with the source CSV gone:
        it continues the stopped run."""
        (work / "orders.csv").unlink()
        result = shell(work, env, run_line)
        require(result.returncode == 0, f"continue: {result.stdout}{result.stderr}")
        require("continued unfinished run" in result.stderr, f"continue: {result.stderr}")
        finished(report(result.stdout), "continue")

    # The command as shown: the script runs the pipeline and prints the total.
    work = prepare("shown")
    result = shell(work, env, "python orders.py")
    require(result.returncode == 0, f"python orders.py: {result.stderr}")
    require(result.stdout == "4000\n", f"paid total: {result.stdout!r}")
    finished(inspect(work, env, "orders.sqlite"), "inspect")

    # From another directory, `run(__file__)` still finds the file; the
    # database and the CSV are the caller's relative paths.
    work = prepare("elsewhere")
    (work / "code").mkdir()
    (work / "orders.py").rename(work / "code/orders.py")
    result = shell(work, env, "python code/orders.py")
    require(result.stdout == "4000\n", f"python code/orders.py: {result.stdout!r}{result.stderr}")
    require((work / "orders.sqlite").is_file() and not (work / "code/orders.sqlite").exists(),
            "the database must be the caller's relative path")

    # A run that stops after one task attempt finishes from the saved rows.
    call = 'db="orders.sqlite")'
    require(source.count(call) == 1, "orders.py no longer passes db=\"orders.sqlite\"")
    work = prepare("stopped", source.replace(call, 'db="orders.sqlite", max_attempts=1)'))
    stopped = shell(work, env, "python orders.py")
    require(stopped.returncode != 0, "a one-attempt run must stop before paid_total")
    require("LocalRunIncomplete" in stopped.stderr, f"stopped run: {stopped.stderr}")
    expect_states(inspect(work, env, "orders.sqlite"),
                  {"read_orders": "succeeded", "paid_total": "ready"})
    resume(work)

    work = prepare("flow-run")
    result = shell(work, env, run_line)
    require(result.returncode == 0, f"{run_line}: {result.stdout}{result.stderr}")
    finished(report(result.stdout), run_line)


def compare(root, env):
    """The RustFlow tab of the compare page, extracted and run as shown."""
    single_file(root, env, "compare", COMPARE, "RustFlow")


def why(root, env):
    """The Why RustFlow page's example, extracted and run as shown."""
    single_file(root, env, "why", WHY)


JOURNEYS = {
    "retry": retry,
    "cancel": cancel,
    "held-task": held_task,
    "resume": resume,
    "control-dag": control_dag,
    "rerun": rerun,
    "asset-roles": asset_roles,
    "compare": compare,
    "why": why,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--guide", action="append", choices=sorted(JOURNEYS),
                        help="run only this guide's journey (repeatable)")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    names = args.guide or list(JOURNEYS)
    try:
        with tempfile.TemporaryDirectory(prefix="rf-guides-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root),
                   "LANG": "C.UTF-8"}
            install(root, wheel, env)
            for name in names:
                started = time.monotonic()
                JOURNEYS[name](new_dir(root, name), dict(env))
                print(f"guide {name}: passed in {time.monotonic() - started:.1f}s", flush=True)
            # Let bodies that outlived a killed runner finish before cleanup.
            time.sleep(1)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f"guide examples failed: {exc}", file=sys.stderr)
        return 1
    print(f"guide examples passed: {', '.join(names)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
