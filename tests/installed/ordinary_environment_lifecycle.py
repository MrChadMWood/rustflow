"""Variable-duration, object, graph-size and budget lifecycle for the ordinary environment.

Every graph runs through the ordinary installed `flow run`/`flow resume` on
local SQLite, first from one venv and then, after that venv is retired, from a
separately installed venv at another path. Plain value plans run on the
execution engine. Tasks have deliberately different durations. One useful
task runs well beyond several 15 s engine leases and the 30 s runner staging
budget; it keeps its original attempt and fence while the lease is renewed,
and its trusted pickle result is stored and accepted afterwards. Python
objects pass between tasks without manual serialization. The per-object
`max_bytes` budget and an explicit absolute task deadline are separate: each
failure names its own class (`output_codec`, `deadline`) and leaves the other
work accepted; a deadline also caps every lease of its attempt.

A 2,000-task fan/chain graph (fan-out, a reverse-named chain, and joins at the
64-upstream per-task bound) runs to completion with exact join values, exact
inspect and an idempotent resume. Plans above the configured or default
limit, and an invalid limit, are refused before any state is written.

A plan's separately configured budgets (which keep it on the renewable
preview route) each end with their documented
outcome: a task over `task_ms` is killed and held (TASK_BUDGET_EXCEEDED), a
renewal that cannot finish within `exchange_ms` holds the attempt
(EXCHANGE_BUDGET_EXCEEDED), and object installation over `staging_ms` is an
accepted failure at `output_write`. Invalid budgets are refused. Inspect, also
on a restored store, shows the recorded budgets. With `--postgres` the large
graph and the task and exchange budgets run on socket-only PostgreSQL 16.
"""

import hashlib
import json
import re
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep, time_ns

from local_preview import command, require
from ordinary_rerun import check_effects
from ordinary_retry import install_sqlite_venv

# The execution engine's attempt lease, renewed while a body runs, and the
# unconfigured runner staging budget (docs/runbooks/local-limits.md).
LEASE_MS = 15_000
STAGING_MS = 30_000
CONTROL_FRAME = 512 * 1024
LARGE_TASKS = 2_000
DEFAULT_PLAN_TASKS = 100_000
LONG_SECONDS = 40
SCALE_BOUND_SECONDS = 900

SPIN = '''\
from pathlib import Path
from time import monotonic, sleep, time_ns


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


def spin(name, seconds):
    """Do useful-looking work for a task-specific duration; record wall times."""
    start = time_ns()
    Path(name + ".entered").touch()
    until = monotonic() + seconds
    while monotonic() < until:
        sleep(0.05)
    Path(name + ".span").write_text(f"{start} {time_ns()}", encoding="ascii")
'''

OBJECTS = SPIN + '''
from flow_sdk.local import task


@task(output_codec="json")
def seed():
    record("seed")
    return {"rows": [[i, -i, i * 0.5] for i in range(30000)], "big": 2**53 + 1,
            "none": None, "flag": False}


@task(inputs={"value": "seed"}, output_codec="pickle")
def quick(value):
    record("quick")
    spin("quick", 0.2)
    return (frozenset({1, 2}), value["big"], b"\\x00\\xff", value["none"], value["flag"])


@task(inputs={"value": "seed"})
def medium(value):
    record("medium")
    spin("medium", 3)
    return len(value["rows"])


@task(inputs={"value": "seed"}, output_codec="pickle")
def long(value):
    record("long")
    spin("long", LONG_SECONDS)
    return {"total": sum(row[0] for row in value["rows"]), "rows": value["rows"],
            "kinds": frozenset({"long"}), "exact": value["big"] + 1}


@task(inputs={"value": "seed"}, output_codec={"id": "json", "max_bytes": 1024})
def oversized(value):
    record("oversized")
    return {"rows": value["rows"][:200]}


@task(inputs={"a": "quick", "b": "medium", "c": "long"})
def join(a, b, c):
    record("join")
    assert type(a) is tuple and a == (frozenset({1, 2}), 2**53 + 1, b"\\x00\\xff", None, False)
    assert type(b) is int and b == 30000
    assert type(c) is dict and type(c["kinds"]) is frozenset and c["exact"] == 2**53 + 2
    assert c["total"] == sum(range(30000)) and c["rows"][29999] == [29999, -29999, 14999.5]
    assert type(c["rows"][1][2]) is float
    return 42
'''.replace("LONG_SECONDS", str(LONG_SECONDS))

DEADLINES = SPIN + '''
from flow_sdk.local import task


@task(deadline_at_ms=CAPPED_MS)
def long_capped():
    record("long_capped")
    spin("long_capped", LONG_SECONDS)
    return False


@task(deadline_at_ms=OVERRUN_MS)
def overrun():
    record("overrun")
    spin("overrun", 20)
    return None


@task
def quick():
    record("quick")
    return 7
'''.replace("LONG_SECONDS", str(LONG_SECONDS))

OBJECT_DEADLINE = '''\
from flow_sdk.local import task


@task(output_codec="json", deadline_at_ms={cutoff})
def producer():
    return {{"value": 1}}


@task(inputs={{"value": "producer"}})
def consumer(value):
    return value["value"]
'''


def now_ms():
    return time_ns() // 1_000_000


def native(db):
    """Durable attempts, acceptances, deadline pins and write scopes of the
    engine deployment (no renewable lease clocks)."""
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return (
            con.execute("SELECT task, id, epoch, state FROM attempt ORDER BY task").fetchall(),
            con.execute("SELECT task, epoch, attempt, status, outcome FROM acceptance "
                        "ORDER BY task").fetchall(),
            con.execute("SELECT task, deadline_at_ms FROM invocation ORDER BY task").fetchall(),
            con.execute("SELECT count(*) FROM invocation WHERE writes != '[]'").fetchone()[0],
        )


def outcomes(db):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return dict(con.execute("SELECT task, status FROM acceptance"))


def codecs(db):
    """Codec descriptors of the stored plan, by contract digest."""
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        [document] = con.execute("SELECT document FROM plan").fetchone()
    return {key: json.loads(value) for key, value in json.loads(document).get("codecs", {}).items()}


def leases(db, task):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return con.execute(
            "SELECT id, epoch, state, lease_until_ms FROM attempt WHERE task = ?", (task,)
        ).fetchall()


def blobs(cas):
    return {path.name: path.read_bytes() for path in cas.glob("sha256/*/*")}


def span(cwd, name):
    start, end = (int(part) for part in (cwd / f"{name}.span").read_text().split())
    return (end - start) / 1e9


def check_output(row, codec_id, descriptors, cas=None):
    """An accepted value in its declared codec: external values are pinned
    exactly by digest and size in the content-addressed store."""
    require(row["state"] == "succeeded", f"expected an accepted value: {row}")
    output = row["outputs"]["return"]
    require(descriptors[output["codec_contract"]]["id"] == codec_id, f"wrong codec: {row}")
    if cas is None:
        require(output["representation"] == "inline", f"expected an inline value: {row}")
        return output["size"]
    require(output["representation"] == "external", f"expected an external value: {row}")
    digest = output["digest"].removeprefix("sha256:")
    blob = cas / "sha256" / digest[:2] / digest[2:]
    data = blob.read_bytes()
    require(hashlib.sha256(data).hexdigest() == digest and len(data) == output["size"],
            "accepted output does not pin the stored bytes")
    return len(data)


def observe_renewal(proc, db, task, entered):
    """Follow one long attempt past its first lease; return distinct lease ends."""
    until = monotonic() + 30
    while not entered.exists():
        require(proc.poll() is None and monotonic() < until, f"{task} never started")
        sleep(0.02)
    [(attempt, epoch, state, first_end)] = leases(db, task)
    require(epoch == 1 and state == "running"
            and LEASE_MS - 10_000 < first_end - now_ms() <= LEASE_MS,
            f"{task}: did not observe the original {LEASE_MS} ms lease")
    seen = {first_end}
    while True:
        rows = leases(db, task)
        require(len(rows) == 1 and rows[0][:2] == (attempt, 1),
                f"{task}: renewal replaced the attempt or fence: {rows}")
        if rows[0][2] != "running":
            break
        seen.add(rows[0][3])
        require(rows[0][3] > now_ms() - 1_000, f"{task}: running attempt lost its lease")
        if proc.poll() is not None:
            break
        sleep(0.25)
    require(max(seen) > first_end and now_ms() > first_end,
            f"{task}: the lease was not renewed beyond its first window: {sorted(seen)}")
    return attempt, sorted(seen)


def run_observed(args, cwd, env, db, task):
    start = monotonic()
    with subprocess.Popen(args, cwd=cwd, env=env, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE) as proc:
        try:
            attempt, seen = observe_renewal(proc, db, task, cwd / f"{task}.entered")
            stdout, stderr = proc.communicate(timeout=120)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate()
    return proc.returncode, stdout.decode(), stderr.decode(), attempt, seen, monotonic() - start


def check_objects(root, installs):
    """Variable durations, a long renewed object task and the size budget."""
    (flow_a, env_a), (flow_b, env_b), retire = installs
    cwd = root / "objects"
    cwd.mkdir()
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    source, db = cwd / "dag.py", cwd / "run.sqlite"
    source.write_text(OBJECTS, encoding="utf-8")
    # Pickle values run code when read: the run trusts them explicitly.
    storage = ["--db", db, "--artifact-root", cas, "--trust-codecs"]
    code, stdout, stderr, attempt, seen, elapsed = run_observed(
        [flow_a, "run", source, *storage, "--slots", "2"], cwd, env_a, db, "long")
    require(code == 1, f"expected exit 1 for the size-limited task, got {code}: {stderr}")
    report = json.loads(stdout)
    require(report["route"] == "engine", "plain object plan left the engine")
    tasks = report["tasks"]
    require(tasks.keys() == {"seed", "quick", "medium", "long", "oversized", "join"},
            "unexpected task report")
    descriptors = codecs(db)
    seed = check_output(tasks["seed"], "json", descriptors, cas)
    require(seed > CONTROL_FRAME, "seed object did not exceed the control frame")
    check_output(tasks["quick"], "pickle", descriptors)
    long = check_output(tasks["long"], "pickle", descriptors, cas)
    require(long > CONTROL_FRAME, "long task object did not exceed the control frame")
    require({k: tasks["medium"].get(k) for k in ("state", "value")}
            == {"state": "succeeded", "value": 30000}, f"medium failed: {tasks['medium']}")
    require({k: tasks["join"].get(k) for k in ("state", "value")}
            == {"state": "succeeded", "value": 42}, f"join failed: {tasks['join']}")
    # The per-object byte budget fails at its own class; no other task,
    # deadline or lease is affected and nothing is accepted for it.
    require(tasks["oversized"]["state"] == "failed"
            and tasks["oversized"]["failure"] == "output_codec"
            and "outputs" not in tasks["oversized"],
            f"size budget did not fail at its own class: {tasks['oversized']}")
    durations = {name: span(cwd, name) for name in ("quick", "medium", "long")}
    require(durations["quick"] < 2 < durations["medium"] < 10
            and durations["long"] * 1000 > 2 * LEASE_MS
            and durations["long"] * 1000 > STAGING_MS,
            f"task durations did not vary as authored: {durations}")
    attempts, accepted, pins, declared = native(db)
    require([(t, e, s) for t, _, e, s in attempts] == [
        ("join", 1, "succeeded"), ("long", 1, "succeeded"), ("medium", 1, "succeeded"),
        ("oversized", 1, "failed"), ("quick", 1, "succeeded"), ("seed", 1, "succeeded"),
    ], f"unexpected attempt states: {attempts}")
    # The size failure is an accepted definitive failure, not a success.
    require(outcomes(db) == {"join": "succeeded", "long": "succeeded", "medium": "succeeded",
                             "oversized": "failed", "quick": "succeeded", "seed": "succeeded"},
            f"unexpected acceptance outcomes: {outcomes(db)}")
    require(dict((t, i) for t, i, _, _ in attempts)["long"] == attempt,
            "long task was accepted under a different attempt than the renewed one")
    require(all(deadline is None for _, deadline in pins), "object tasks gained a deadline")
    require(declared == 0, "ordinary object passing recorded a write scope")
    effects = dict.fromkeys(("seed", "quick", "medium", "long", "oversized", "join"), 1)
    check_effects(cwd, effects)
    stored = blobs(cas)
    retained = native(db)

    # Exact resume from a separately installed venv at another path repeats
    # no body, encode, write or decode work and keeps every receipt.
    retire()
    resumed = command("exact object resume in the new venv",
                      [flow_b, "resume", source, *storage], cwd, env_b, code=1)
    require(json.loads(resumed) == report, "exact resume changed the object report")
    require(native(db) == retained and blobs(cas) == stored,
            "exact resume changed native state or managed bytes")
    check_effects(cwd, effects)
    source.unlink()
    inspected = command("source-free inspect", [flow_b, "inspect", "--db", db], cwd, env_b)
    require(json.loads(inspected) == report, "source-free inspection changed the report")
    return {"durations_s": {k: round(v, 2) for k, v in durations.items()},
            "renewed_leases": len(seen), "elapsed_s": round(elapsed, 1),
            "seed_bytes": seed, "long_bytes": long}


def check_deadlines(root, installs):
    """An absolute task deadline caps every lease and fails only its own task."""
    (flow_a, env_a), (flow_b, env_b), _ = installs
    cwd = root / "deadlines"
    cwd.mkdir()
    source, db = cwd / "dag.py", cwd / "run.sqlite"
    start = now_ms()
    capped, overrun = start + 120_000, start + 10_000
    source.write_text(DEADLINES.replace("CAPPED_MS", str(capped)).replace("OVERRUN_MS", str(overrun)),
                      encoding="utf-8")
    code, stdout, stderr, attempt, seen, _ = run_observed(
        [flow_a, "run", source, "--db", db, "--slots", "2"], cwd, env_a, db, "long_capped")
    # The overrun body is stopped at its deadline: an accepted failure.
    require(code == 1, f"expected the overrun to fail its run: {code} {stderr}")
    tasks = json.loads(stdout)["tasks"]
    require(tasks["overrun"]["state"] == "failed" and tasks["overrun"]["failure"] == "deadline",
            f"overrun did not fail at its deadline: {tasks}")
    require({k: tasks["long_capped"].get(k) for k in ("state", "value")}
            == {"state": "succeeded", "value": False}
            and {k: tasks["quick"].get(k) for k in ("state", "value")}
            == {"state": "succeeded", "value": 7}, f"deadline affected other work: {tasks}")
    require(max(seen) <= capped, "renewal extended a lease past the absolute task deadline")
    [(_, _, _, overrun_lease)] = leases(db, "overrun")
    require(overrun_lease <= overrun, "a lease outlived the overrun task's deadline")
    require(span(cwd, "long_capped") * 1000 > 2 * LEASE_MS,
            "long task did not outlive the lease")
    attempts, accepted, pins, _ = native(db)
    require(pins == [("long_capped", capped), ("overrun", overrun), ("quick", None)],
            f"unexpected deadline pins: {pins}")
    require([(t, e, s) for t, _, e, s in attempts] == [
        ("long_capped", 1, "succeeded"), ("overrun", 1, "failed"), ("quick", 1, "succeeded"),
    ], f"unexpected attempt states: {attempts}")
    retained = native(db)
    # The overrun body started once and was stopped before it finished.
    require(not (cwd / "overrun.span").exists(), "overrun body ran past its deadline")
    effects = {"long_capped": 1, "overrun": 1, "quick": 1}
    check_effects(cwd, effects)
    inspected = json.loads(command("inspect failed deadline", [flow_b, "inspect", "--db", db],
                                   cwd, env_b))
    require(inspected == json.loads(stdout), "inspection changed the deadline outcome")
    require(native(db) == retained, "inspection changed native state or reset a deadline")
    check_effects(cwd, effects)

    # A fresh unconfigured managed-object graph pins the same cutoff: the
    # producer's object is accepted before it and its consumer reads it.
    objects = root / "object-deadline"
    objects.mkdir()
    (objects / "cas").mkdir(mode=0o700)
    (objects / "dag.py").write_text(OBJECT_DEADLINE.format(cutoff=start + 600_000),
                                    encoding="utf-8")
    object_db = objects / "run.sqlite"
    report = json.loads(command("object deadline runs", [
        flow_b, "run", objects / "dag.py", "--db", object_db,
        "--artifact-root", objects / "cas",
    ], objects, env_b))
    require(report["tasks"]["consumer"].get("value") == 1,
            f"object deadline graph did not pass its object: {report}")
    check_output(report["tasks"]["producer"], "json", codecs(object_db))
    _, accepted, pins, _ = native(object_db)
    require(pins == [("consumer", None), ("producer", start + 600_000)],
            f"unexpected object deadline pins: {pins}")
    require(len(accepted) == 2, "object deadline graph did not accept both tasks")
    return {"renewed_leases": len(seen), "cap_ms_after_start": capped - start}


def large_source(total, budgets=None):
    """A root, a scalar fan-out, a reverse-named chain and fan-in joins.

    Every join has the per-task maximum of 64 upstreams (63 fan members and the
    chain tail). The chain's successors sort before their predecessors, so a
    readiness sweep that restarted from the first key would be quadratic.
    """
    chain = total // 5
    joins = 8
    fan = total - 1 - chain - joins
    lines = ["from flow_sdk.local import task", ""]
    if budgets is not None:
        lines += [f"budgets = {budgets!r}", ""]
    lines += ["@task", "def r():", "    return 1", ""]
    for i in range(fan):
        lines += [f"@task(inputs={{'value': 'r'}})", f"def f{i:05d}(value):",
                  f"    return value + {i}", ""]
    previous = "r"
    for i in reversed(range(chain)):
        lines += [f"@task(inputs={{'value': '{previous}'}})", f"def c{i:05d}(value):",
                  "    return value + 1", ""]
        previous = f"c{i:05d}"
    expected = {}
    for j in range(joins):
        members = [f"f{i:05d}" for i in range(j * 64, j * 64 + 63)]
        bindings = {f"p{k}": name for k, name in enumerate(members)}
        bindings["tail"] = previous
        params = ", ".join(bindings)
        lines += [f"@task(inputs={bindings!r})", f"def j{j}({params}):",
                  f"    return {' + '.join(bindings)}", ""]
        expected[f"j{j}"] = sum(1 + int(name[1:]) for name in members) + 1 + chain
    return "\n".join(lines), expected


def fanout_only(count):
    lines = ["from flow_sdk.local import task", ""]
    for i in range(count):
        lines += ["@task", f"def t{i:06d}():", "    return 1", ""]
    return "\n".join(lines)


def long_command(label, args, cwd, env, timeout=SCALE_BOUND_SECONDS):
    """Like local_preview.command, with a bound sized for the large graph."""
    result = subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True,
                            timeout=timeout, check=False)
    require(result.returncode == 0,
            f"{label}: expected exit 0, got {result.returncode}\nstderr: {result.stderr}")
    return result.stdout


def check_large(label, run, inspect, resume, retained, total, expected, bound):
    """One large fan/chain graph: all accepted, joins exact, resume idempotent."""
    start = monotonic()
    report = json.loads(run())
    elapsed = monotonic() - start
    tasks = report["tasks"]
    require(len(tasks) == total
            and report["route"] == "engine"
            and all(row["state"] == "succeeded" for row in tasks.values()),
            f"{label}: not every task succeeded")
    for name, value in expected.items():
        require(tasks[name]["value"] == value, f"{label}: wrong join value for {name}")
    require(elapsed < bound, f"{label}: took {elapsed:.1f}s")
    before = retained()
    require(json.loads(inspect()) == report, f"{label}: inspect differs from the run")
    again = json.loads(resume())
    require(again == report and retained() == before,
            f"{label}: exact resume repeated work or changed state")
    return {"tasks": total, "elapsed_s": round(elapsed, 1)}


def check_refusals(cwd, flow, env, source_text):
    """Over-limit plans and invalid limits are refused before any state."""
    cwd.mkdir()
    (cwd / "cas").mkdir(mode=0o700)
    source = cwd / "dag.py"
    source.write_text(source_text, encoding="utf-8")
    total = source_text.count("@task")
    small = {**env, "RUSTFLOW_MAX_PLAN_TASKS": str(total - 1)}
    cases = [
        ("configured plan", [flow, "plan", source], small,
         f"PLAN_TOO_LARGE: the plan has more than {total - 1} tasks, the configured limit"),
        ("configured run", [flow, "run", source, "--db", cwd / "run.sqlite"], small,
         f"PLAN_TOO_LARGE: the plan has more than {total - 1} tasks, the configured limit"),
        ("invalid limit", [flow, "run", source, "--db", cwd / "run.sqlite"],
         {**env, "RUSTFLOW_MAX_PLAN_TASKS": "100001"}, "PLAN_LIMIT_INVALID"),
    ]
    over = cwd / "over.py"
    over.write_text(fanout_only(DEFAULT_PLAN_TASKS + 1), encoding="utf-8")
    cases.append(("default run", [flow, "run", over, "--db", cwd / "run.sqlite"], env,
                  f"PLAN_TOO_LARGE: the plan has more than {DEFAULT_PLAN_TASKS} tasks"))
    for label, args, case_env, message in cases:
        result = subprocess.run(args, cwd=cwd, env=case_env, capture_output=True, text=True,
                                timeout=300)
        require(result.returncode == 2 and not result.stdout.strip()
                and message in result.stderr,
                f"{label}: oversized graph was not refused precisely: {result.stderr}")
    require(not list(cwd.glob("run.sqlite*")) and not list((cwd / "cas").iterdir()),
            "oversized graph refusal wrote state")
    # Exactly at the configured limit the same plan is accepted by the planner.
    exact = {**env, "RUSTFLOW_MAX_PLAN_TASKS": str(total)}
    long_command("plan at the configured limit", [flow, "plan", source], cwd, exact)
    return {"refused_above": total - 1, "default_limit": DEFAULT_PLAN_TASKS}


def check_scale(root, installs):
    """A large fan/chain graph far beyond the specialized-route size on SQLite."""
    _, (flow, env), _ = installs
    source_text, expected = large_source(LARGE_TASKS)
    cwd = root / "scale"
    cwd.mkdir()
    source, db = cwd / "dag.py", cwd / "run.sqlite"
    source.write_text(source_text, encoding="utf-8")
    storage = ["--db", db]
    measured = check_large(
        "sqlite large graph",
        lambda: long_command("large graph run", [flow, "run", source, *storage,
                                                 "--slots", "2"], cwd, env),
        lambda: long_command("large graph inspect", [flow, "inspect", *storage], cwd, env),
        lambda: long_command("large graph resume", [flow, "resume", source, *storage],
                             cwd, env),
        lambda: native(db),
        LARGE_TASKS, expected, SCALE_BOUND_SECONDS,
    )
    attempts, accepted, _, _ = native(db)
    require(len(attempts) == len(accepted) == LARGE_TASKS
            and all(epoch == 1 for _, _, epoch, _ in attempts),
            "large graph: expected one accepted first attempt per task")
    measured["refusals"] = check_refusals(root / "scale-over", flow, env, source_text)
    return measured


BUDGET_TASKS = """\
from pathlib import Path
from time import sleep

from flow_sdk.local import task

budgets = %r


@task
def quick():
    return 7


@task(after=["quick"])
def slow():
    Path("slow.entered").touch()
    sleep(%d)
    return 1
"""

STAGING_TASKS = """\
from flow_sdk.local import task

budgets = %r


@task
def small():
    return 1


@task(after=["small"], output_codec={"id": "pickle", "max_bytes": 67108864})
def large():
    return b"x" * (16 * 1024 * 1024)
"""


def held_report(out):
    """A budget error exits 2; a route that still reports shows the task held."""
    if not out.strip():
        return True
    tasks = json.loads(out)["tasks"]
    return tasks["quick"]["status"] == "succeeded" and tasks["slow"]["status"] == "held"


def wait_for(path, proc, seconds=60):
    until = monotonic() + seconds
    while not path.exists():
        require(proc.poll() is None and monotonic() < until, f"{path.name} never appeared")
        sleep(0.02)


def budget_run(args, cwd, env, hold=None):
    """Run a budget plan; ``hold`` runs while ``slow`` is executing."""
    start = monotonic()
    with subprocess.Popen(args, cwd=cwd, env=env, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE) as proc:
        try:
            if hold is not None:
                wait_for(cwd / "slow.entered", proc)
                hold()
            stdout, stderr = proc.communicate(timeout=180)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate()
    return proc.returncode, stdout.decode(), stderr.decode(), monotonic() - start


def hold_sqlite_writer(db, seconds):
    """Hold the SQLite write lock so one renewal exchange cannot complete."""
    def hold():
        with closing(sqlite3.connect(db, timeout=10, isolation_level=None)) as con:
            con.execute("BEGIN IMMEDIATE")
            sleep(seconds)
            con.execute("ROLLBACK")
    return hold


def check_budget_outcomes(label, cwd, flow, env, storage, inspect, hold_exchange):
    """Task, exchange and staging budgets each end with their documented outcome."""
    measured = {}
    # Task budget: the process group is killed and the attempt is held.
    task_budget = {"task_ms": 2_000, "exchange_ms": 1_000, "staging_ms": 1_000}
    case = cwd / "task-budget"
    case.mkdir()
    source = case / "dag.py"
    source.write_text(BUDGET_TASKS % (task_budget, 60), encoding="utf-8")
    code, out, err, elapsed = budget_run([flow, "run", source, *storage(case)], case, env)
    require(code == 2 and held_report(out) and "TASK_BUDGET_EXCEEDED" in err and elapsed < 30,
            f"{label} task budget: exit {code} after {elapsed:.1f}s: {err} stdout={out}")
    view = json.loads(inspect(case))
    require(view["tasks"]["quick"]["status"] == "succeeded"
            and view["tasks"]["slow"]["status"] == "held"
            and view["budgets"] == task_budget,
            f"{label} task budget: unexpected retained state {view}")
    measured["task_s"] = round(elapsed, 1)

    # Exchange budget: one renewal cannot finish while a writer holds the store.
    exchange_budget = {"task_ms": 60_000, "exchange_ms": 1_000, "staging_ms": 1_000}
    case = cwd / "exchange-budget"
    case.mkdir()
    source = case / "dag.py"
    source.write_text(BUDGET_TASKS % (exchange_budget, 20), encoding="utf-8")
    code, out, err, elapsed = budget_run([flow, "run", source, *storage(case)], case, env,
                                         hold=hold_exchange(case))
    require(code == 2 and held_report(out) and "EXCHANGE_BUDGET_EXCEEDED" in err and elapsed < 60,
            f"{label} exchange budget: exit {code} after {elapsed:.1f}s: {err}")
    view = json.loads(inspect(case))
    require(view["tasks"]["quick"]["status"] == "succeeded"
            and view["tasks"]["slow"]["status"] in ("held", "pending")
            and view["budgets"] == exchange_budget,
            f"{label} exchange budget: unexpected retained state {view}")
    measured["exchange_s"] = round(elapsed, 1)

    # Invalid budgets are refused before any state is written.
    case = cwd / "invalid-budget"
    case.mkdir()
    source = case / "dag.py"
    source.write_text(BUDGET_TASKS % ({"task_ms": 60_000, "exchange_ms": 1_000,
                                       "staging_ms": 7_000}, 1), encoding="utf-8")
    result = subprocess.run([flow, "run", source, *storage(case)], cwd=case, env=env,
                            capture_output=True, text=True, timeout=60)
    require(result.returncode == 2 and "BUDGETS_INVALID" in result.stderr
            and not result.stdout.strip(),
            f"{label} invalid budgets were not refused: {result.stderr}")
    return measured


def check_staging_budget(cwd, flow, env, storage, inspect):
    """Staging budget: object installation over budget is an accepted failure."""
    staging_budget = {"task_ms": 60_000, "exchange_ms": 5_000, "staging_ms": 10}
    cwd.mkdir()
    source = cwd / "dag.py"
    source.write_text(STAGING_TASKS % (staging_budget,), encoding="utf-8")
    code, out, err, elapsed = budget_run([flow, "run", source, *storage(cwd)], cwd, env)
    report = json.loads(out)
    require(code == 1 and report["tasks"]["small"]["status"] == "succeeded"
            and report["tasks"]["large"]["status"] == "failed"
            and report["tasks"]["large"].get("stage") == "output_write",
            f"staging budget: exit {code}: {out} {err}")
    view = json.loads(inspect(cwd))
    require(view["budgets"] == staging_budget and view["tasks"] == report["tasks"],
            f"staging budget: unexpected retained state {view}")
    return {"staging_s": round(elapsed, 1), "stage": "output_write"}


def check_sqlite_budgets(root, installs):
    _, (flow, env), _ = installs
    cwd = root / "budgets"
    cwd.mkdir()

    def storage(case):
        # Scalar plans; only the managed-object staging case adds a CAS root.
        if case.name != "staging-budget":
            return ["--db", case / "run.sqlite"]
        cas = case / "cas"
        cas.mkdir(mode=0o700, exist_ok=True)
        return ["--db", case / "run.sqlite", "--artifact-root", cas]

    def inspect(case):
        return command("budget inspect", [flow, "inspect", "--db", case / "run.sqlite"],
                       case, env)

    measured = check_budget_outcomes(
        "sqlite", cwd, flow, env, storage, inspect,
        lambda case: hold_sqlite_writer(case / "run.sqlite", 4))
    measured.update(check_staging_budget(cwd / "staging-budget", flow, env, storage, inspect))
    # A copied (restored) store shows the same recorded budgets without source.
    restored = cwd / "restored"
    restored.mkdir()
    with closing(sqlite3.connect(cwd / "task-budget/run.sqlite")) as live, \
            closing(sqlite3.connect(restored / "run.sqlite")) as copy:
        live.backup(copy)
    view = json.loads(inspect(restored))
    require(view["budgets"] == {"task_ms": 2_000, "exchange_ms": 1_000, "staging_ms": 1_000},
            f"restored store lost its budgets: {view}")
    return measured


def run_postgres(root, wheel, image):
    """The large graph and the task/exchange budgets on socket-only PostgreSQL 16."""
    import shutil

    from postgres_preview import Journey

    docker = shutil.which("docker")
    require(docker is not None, "Docker with a cached PostgreSQL 16 image is required")
    journey = Journey(root, Path(docker).resolve())
    journey.install(wheel)
    measured = {}
    with journey.server(image):
        version = journey.sql("postgres", "SHOW server_version").strip()
        source_text, expected = large_source(LARGE_TASKS)
        cwd = root / "pg-scale"
        cwd.mkdir()
        source = cwd / "dag.py"
        source.write_text(source_text, encoding="utf-8")
        journey.sql("postgres", "CREATE DATABASE scale")
        env = journey.flow_env("scale")

        def call(label, *args, timeout=SCALE_BOUND_SECONDS):
            return journey.command(label, [journey.flow, *args], cwd=cwd, env=env,
                                   timeout=timeout)

        measured["scale"] = check_large(
            "postgres large graph",
            lambda: call("large graph run", "run", source, "--postgres", "--slots", "2"),
            lambda: call("large graph inspect", "inspect", "--postgres"),
            lambda: call("large graph resume", "resume", source, "--postgres"),
            lambda: journey.sql("scale", "SELECT count(*), max(epoch) FROM flow_native_v2.attempt"),
            LARGE_TASKS, expected, SCALE_BOUND_SECONDS,
        )
        require(journey.sql("scale", "SELECT count(*), max(epoch) FROM flow_native_v2.attempt")
                .strip() == f"{LARGE_TASKS}|1", "postgres large graph: extra attempts")

        counter = iter(range(100))
        databases = {}

        def storage(case):
            if case not in databases:
                databases[case] = f"budget_{next(counter)}"
                journey.sql("postgres", f"CREATE DATABASE {databases[case]}")
            return ["--postgres"]

        def env_for(case):
            return journey.flow_env(databases[case])

        def inspect(case):
            return journey.command("budget inspect", [journey.flow, "inspect", "--postgres"],
                                   cwd=case, env=env_for(case))

        def hold_row(case):
            def hold():
                journey.sql(databases[case],
                            "BEGIN; SELECT 1 FROM flow_native_v1.attempt WHERE task = 'slow' "
                            "FOR UPDATE; SELECT pg_sleep(4); COMMIT;")
            return hold

        budgets = root / "pg-budgets"
        budgets.mkdir()
        flow = journey.flow
        measured["budgets"] = check_budget_outcomes_postgres(
            budgets, flow, storage, env_for, inspect, hold_row)
        # A dump restored into a fresh database verifies its format and
        # shows the recorded budgets.
        task_db = databases[budgets / "task-budget"]
        journey.sql("postgres", "CREATE DATABASE restored")
        journey.command("dump and restore", [
            *journey.docker, "exec", journey.name, "sh", "-c",
            f"pg_dump -h /run/rustflow -U postgres -Fc {task_db} | "
            "pg_restore -h /run/rustflow -U postgres -d restored --no-owner"])
        view = json.loads(journey.command(
            "restored inspect", [flow, "inspect", "--postgres"], cwd=budgets,
            env=journey.flow_env("restored")))
        require(view["budgets"] == {"task_ms": 2_000, "exchange_ms": 1_000,
                                    "staging_ms": 1_000},
                f"restored PostgreSQL store lost its budgets: {view}")
    return version, measured


def check_budget_outcomes_postgres(cwd, flow, storage, env_for, inspect, hold_row):
    measured = {}
    for name, budgets, seconds, hold, marker, statuses in (
        ("task-budget", {"task_ms": 2_000, "exchange_ms": 1_000, "staging_ms": 1_000}, 60,
         None, "TASK_BUDGET_EXCEEDED", ("held",)),
        ("exchange-budget", {"task_ms": 60_000, "exchange_ms": 1_000, "staging_ms": 1_000}, 20,
         hold_row, "EXCHANGE_BUDGET_EXCEEDED", ("held", "pending")),
    ):
        case = cwd / name
        case.mkdir()
        source = case / "dag.py"
        source.write_text(BUDGET_TASKS % (budgets, seconds), encoding="utf-8")
        args = [flow, "run", source, *storage(case)]
        code, out, err, elapsed = budget_run(args, case, env_for(case),
                                             hold=hold(case) if hold else None)
        require(code == 2 and held_report(out) and marker in err and elapsed < 60,
                f"postgres {name}: exit {code} after {elapsed:.1f}s: {err}")
        view = json.loads(inspect(case))
        require(view["tasks"]["quick"]["status"] == "succeeded"
                and view["tasks"]["slow"]["status"] in statuses
                and view["budgets"] == budgets,
                f"postgres {name}: unexpected retained state {view}")
        measured[name] = round(elapsed, 1)
    return measured


def tested_versions(flow, env, cwd):
    """The actually exercised versions, separate from the support direction."""
    python = flow.with_name("python")
    report = json.loads(command("environment", [flow, "environment"], cwd, env))
    native_binary = Path(command("locate native runner", [
        python, "-I", "-c",
        "import flow_sdk, pathlib; print(pathlib.Path(flow_sdk.__file__).parent "
        "/ '_bin' / 'flow-local')"], cwd, env).strip())
    match = re.search(rb'"sqlite_version": "(3\.\d+\.\d+)"', native_binary.read_bytes())
    require(match is not None, "embedded SQLite version not found in the native runner")
    return {
        "python": f"{report['python']['implementation']} {report['python']['version']}",
        "platform": f"{report['platform']['system']} {report['platform']['machine']}",
        "distribution": f"{report['distribution']['name']} {report['distribution']['version']}",
        "sqlite": f"{match.group(1).decode()} (bundled in the native runner)",
    }


def run(root, wheel):
    first, second = root / "first-install", root / "new-install"
    for directory in (first, second):
        directory.mkdir()
    flow_a, env_a = install_sqlite_venv(first, wheel)
    flow_b, env_b = install_sqlite_venv(second, wheel)
    versions = tested_versions(flow_b, env_b, second)
    retired = []

    def retire():
        if not retired:
            first.rename(root / "retired-install")
            retired.append(True)

    # The deadline journey runs from the first venv before it is retired.
    deadline_installs = ((flow_a, env_a), (flow_b, env_b), retire)
    measured = {"deadlines": check_deadlines(root, deadline_installs)}
    measured["objects"] = check_objects(root, deadline_installs)
    measured["scale"] = check_scale(root, deadline_installs)
    measured["budgets"] = check_sqlite_budgets(root, deadline_installs)
    return versions, measured
