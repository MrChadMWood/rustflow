"""Variable-duration, object and graph-size lifecycle for the ordinary environment.

Every graph runs through the ordinary installed `flow run`/`flow resume` on
local SQLite, first from one venv and then, after that venv is retired, from a
separately installed venv at another path. Tasks have deliberately different
durations. One useful task runs well beyond the fixed 35 s claim lease, the
5 s control-store exchange budget and the 30 s runner staging budget; it keeps
its original attempt and fence while the native lease is renewed, and its
trusted pickle result is staged and accepted afterwards. Python objects pass
between tasks without manual serialization. The per-object `max_bytes` budget,
an explicit absolute task deadline and the fixed lease/exchange/staging and
child-wait budgets are separate: each refusal names its own stage and leaves
the other work accepted. A fan-out graph and a deep object chain use the
largest graph the preview plan accepts (64 tasks); one more task is refused
before any state is written.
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

# Fixed product budgets of the unconfigured renewable SQLite route (see
# docs/runbooks/local-preview.md, "Linux process and resource controls").
LEASE_MS = 35_000
EXCHANGE_MS = 5_000
STAGING_MS = 30_000
CONTROL_FRAME = 512 * 1024
PLAN_TASKS = 64
LONG_SECONDS = 40
SCALE_BOUND_SECONDS = 240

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
    """Durable attempts and acceptances (no renewable lease clocks)."""
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return (
            con.execute("SELECT task, id, epoch, state FROM attempt ORDER BY task").fetchall(),
            con.execute("SELECT * FROM accepted ORDER BY task").fetchall(),
            con.execute("SELECT task, deadline_at_ms FROM invocation ORDER BY task").fetchall(),
            con.execute("SELECT count(*) FROM declared_write").fetchone()[0],
        )


def succeeded(db):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return dict(con.execute("SELECT task, succeeded FROM accepted"))


def leases(db, task):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        return con.execute(
            "SELECT id, epoch, state, deadline FROM attempt WHERE task = ?", (task,)
        ).fetchall()


def blobs(cas):
    return {path.name: path.read_bytes() for path in cas.glob("*/blob-*")}


def span(cwd, name):
    start, end = (int(part) for part in (cwd / f"{name}.span").read_text().split())
    return (end - start) / 1e9


def check_blob(row, codec_id, cas):
    require(row.keys() == {"status", "worker", "object"} and row["status"] == "succeeded",
            f"expected an accepted object: {row}")
    ref = row["object"]["artifact"]
    require(row["object"]["codec"]["id"] == codec_id, f"wrong codec: {row}")
    digest = ref["blob_digest"].removeprefix("sha256:")
    [blob] = cas.glob(f"*/blob-{digest}")
    data = blob.read_bytes()
    require(hashlib.sha256(data).hexdigest() == digest and str(len(data)) == ref["byte_count"],
            "accepted reference does not pin the managed bytes")
    return data


def observe_renewal(proc, db, task, entered):
    """Follow one long attempt past its first lease; return distinct deadlines."""
    until = monotonic() + 30
    while not entered.exists():
        require(proc.poll() is None and monotonic() < until, f"{task} never started")
        sleep(0.02)
    [(attempt, epoch, state, first_end)] = leases(db, task)
    require(epoch == 1 and state == "dispatch"
            and LEASE_MS - 10_000 < first_end - now_ms() <= LEASE_MS,
            f"{task}: did not observe the original {LEASE_MS} ms lease")
    seen = {first_end}
    while True:
        rows = leases(db, task)
        require(len(rows) == 1 and rows[0][:2] == (attempt, 1),
                f"{task}: renewal replaced the attempt or fence: {rows}")
        if rows[0][2] != "dispatch":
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
    storage = ["--db", db, "--artifact-root", cas]
    code, stdout, stderr, attempt, seen, elapsed = run_observed(
        [flow_a, "run", source, *storage, "--workers", "2"], cwd, env_a, db, "long")
    require(code == 1, f"expected exit 1 for the size-limited task, got {code}: {stderr}")
    report = json.loads(stdout)
    tasks = report["tasks"]
    require(tasks.keys() == {"seed", "quick", "medium", "long", "oversized", "join"},
            "unexpected task report")
    seed = check_blob(tasks["seed"], "json", cas)
    require(len(seed) > CONTROL_FRAME, "seed object did not exceed the control frame")
    check_blob(tasks["quick"], "pickle", cas)
    long = check_blob(tasks["long"], "pickle", cas)
    require(len(long) > CONTROL_FRAME, "long task object did not exceed the control frame")
    require({k: tasks["medium"].get(k) for k in ("status", "value")}
            == {"status": "succeeded", "value": 30000}, f"medium failed: {tasks['medium']}")
    require({k: tasks["join"].get(k) for k in ("status", "value")}
            == {"status": "succeeded", "value": 42}, f"join failed: {tasks['join']}")
    # The per-object byte budget refuses at its own stage; no other task,
    # deadline or lease is affected and nothing is accepted for it.
    require(tasks["oversized"].keys() == {"status", "worker", "stage"}
            and tasks["oversized"]["status"] == "failed"
            and tasks["oversized"]["stage"] == "size_limit",
            f"size budget did not refuse at its own stage: {tasks['oversized']}")
    durations = {name: span(cwd, name) for name in ("quick", "medium", "long")}
    require(durations["quick"] < 2 < durations["medium"] < 10
            and durations["long"] * 1000 > LEASE_MS + EXCHANGE_MS
            and durations["long"] * 1000 > STAGING_MS,
            f"task durations did not vary as authored: {durations}")
    attempts, accepted, pins, declared = native(db)
    require([(t, e, s) for t, _, e, s in attempts] == [
        ("join", 1, "accepted"), ("long", 1, "accepted"), ("medium", 1, "accepted"),
        ("oversized", 1, "accepted"), ("quick", 1, "accepted"), ("seed", 1, "accepted"),
    ], f"unexpected attempt states: {attempts}")
    # The size refusal is an accepted definitive failure, not a success.
    require(succeeded(db) == {"join": 1, "long": 1, "medium": 1, "oversized": 0, "quick": 1,
                              "seed": 1}, f"unexpected acceptance outcomes: {succeeded(db)}")
    require(dict((t, i) for t, i, _, _ in attempts)["long"] == attempt,
            "long task was accepted under a different attempt than the renewed one")
    require(all(deadline is None for _, deadline in pins), "object tasks gained a deadline")
    require(declared == 0, "ordinary object passing recorded asset coverage")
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
            "renewed_deadlines": len(seen), "elapsed_s": round(elapsed, 1),
            "seed_bytes": len(seed), "long_bytes": len(long)}


def check_deadlines(root, installs):
    """An absolute task deadline caps renewal and fails only its own task."""
    (flow_a, env_a), (flow_b, env_b), _ = installs
    cwd = root / "deadlines"
    cwd.mkdir()
    source, db = cwd / "dag.py", cwd / "run.sqlite"
    start = now_ms()
    capped, overrun = start + 120_000, start + 10_000
    source.write_text(DEADLINES.replace("CAPPED_MS", str(capped)).replace("OVERRUN_MS", str(overrun)),
                      encoding="utf-8")
    code, stdout, stderr, attempt, seen, _ = run_observed(
        [flow_a, "run", source, "--db", db, "--workers", "2"], cwd, env_a, db, "long_capped")
    require(code == 2 and "local worker authority could not be confirmed" in stderr,
            f"expected the held overrun to report unconfirmed authority: {code} {stderr}")
    tasks = json.loads(stdout)["tasks"]
    require(tasks["overrun"] == {"status": "held"}, f"overrun was not held: {tasks}")
    require({k: tasks["long_capped"].get(k) for k in ("status", "value")}
            == {"status": "succeeded", "value": False}
            and {k: tasks["quick"].get(k) for k in ("status", "value")}
            == {"status": "succeeded", "value": 7}, f"deadline affected other work: {tasks}")
    require(max(seen) <= capped, "renewal extended a lease past the absolute task deadline")
    require(span(cwd, "long_capped") * 1000 > LEASE_MS + EXCHANGE_MS,
            "long task did not outlive the lease")
    attempts, accepted, pins, _ = native(db)
    require(pins == [("long_capped", capped), ("overrun", overrun), ("quick", None)],
            f"unexpected deadline pins: {pins}")
    require([(t, e, s) for t, _, e, s in attempts] == [
        ("long_capped", 1, "accepted"), ("overrun", 1, "held"), ("quick", 1, "accepted"),
    ], f"unexpected attempt states: {attempts}")
    retained = native(db)
    effects = {"long_capped": 1, "overrun": 1, "quick": 1}
    check_effects(cwd, effects)
    inspected = json.loads(command("inspect held deadline", [flow_b, "inspect", "--db", db],
                                   cwd, env_b))
    require(inspected["tasks"]["overrun"] == {"status": "held"}
            and inspected["tasks"]["long_capped"] == tasks["long_capped"],
            "inspection changed the deadline outcome")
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
    require(report["tasks"]["consumer"].get("value") == 1
            and report["tasks"]["producer"]["object"]["codec"]["id"] == "json",
            f"object deadline graph did not pass its object: {report}")
    _, accepted, pins, _ = native(object_db)
    require(pins == [("consumer", None), ("producer", start + 600_000)],
            f"unexpected object deadline pins: {pins}")
    require(len(accepted) == 2, "object deadline graph did not accept both tasks")
    return {"renewed_deadlines": len(seen), "cap_ms_after_start": capped - start}


def fanout_source(count):
    lines = [
        "from time import sleep", "from flow_sdk.local import task", "",
        "@task(output_codec='json')", "def seed():",
        "    return {'base': 2**53 + 1, 'pad': 'x' * 600000}", "",
    ]
    names = [f"m{i:02d}" for i in range(count - 2)]
    for i, name in enumerate(names):
        codec = ("'json'", "'pickle'", None)[i % 3]
        options = f", output_codec={codec}" if codec else ""
        value = ("{'i': %d, 'v': value['base'] + %d}" % (i, i),
                 "(%d, frozenset({value['base'] + %d}))" % (i, i),
                 "value['base'] + %d" % i)[i % 3]
        lines += [f"@task(inputs={{'value': 'seed'}}{options})", f"def {name}(value):",
                  "    assert len(value['pad']) == 600000",
                  f"    sleep({(i % 7) * 0.05})", f"    return {value}", ""]
    checks = []
    for i, name in enumerate(names):
        expected = ("{'i': %d, 'v': 2**53 + 1 + %d}" % (i, i),
                    "(%d, frozenset({2**53 + 1 + %d}))" % (i, i),
                    "2**53 + 1 + %d" % i)[i % 3]
        checks.append(f"    assert {name} == {expected}")
    inputs = ", ".join(f"'{name}': '{name}'" for name in names)
    lines += [f"@task(inputs={{{inputs}}})", f"def join({', '.join(names)}):", *checks,
              f"    return {len(names)}", ""]
    return "\n".join(lines)


def chain_source(count):
    lines = ["from flow_sdk.local import task", "",
             "@task(output_codec='pickle')", "def c00():",
             "    return (0, frozenset({0}), b'\\x00' * 4096)", ""]
    for i in range(1, count):
        lines += [f"@task(inputs={{'value': 'c{i - 1:02d}'}}, output_codec='pickle')",
                  f"def c{i:02d}(value):",
                  f"    assert value[0] == {i - 1} and value[1] == frozenset(range({i}))",
                  f"    return ({i}, value[1] | {{{i}}}, value[2])", ""]
    return "\n".join(lines)


def check_scale(root, installs):
    """The largest accepted graphs: a 64-task fan-out/fan-in and a 64-deep chain."""
    _, (flow, env), _ = installs
    measured = {}
    for name, source_text, sink, value in (
        ("fanout", fanout_source(PLAN_TASKS), "join", PLAN_TASKS - 2),
        ("chain", chain_source(PLAN_TASKS), f"c{PLAN_TASKS - 1:02d}", None),
    ):
        cwd = root / f"scale-{name}"
        cwd.mkdir()
        cas = cwd / "cas"
        cas.mkdir(mode=0o700)
        source, db = cwd / "dag.py", cwd / "run.sqlite"
        source.write_text(source_text, encoding="utf-8")
        storage = ["--db", db, "--artifact-root", cas]
        start = monotonic()
        report = json.loads(command(f"{name} graph run", [
            flow, "run", source, *storage, "--workers", "2"], cwd, env))
        elapsed = monotonic() - start
        tasks = report["tasks"]
        require(len(tasks) == PLAN_TASKS
                and all(row["status"] == "succeeded" for row in tasks.values()),
                f"{name}: not every task succeeded")
        if value is not None:
            require(tasks[sink]["value"] == value, f"{name}: wrong sink value")
        else:
            check_blob(tasks[sink], "pickle", cas)
        require(elapsed < SCALE_BOUND_SECONDS, f"{name}: took {elapsed:.1f}s")
        attempts, accepted, _, declared = native(db)
        require(len(attempts) == len(accepted) == PLAN_TASKS
                and all(epoch == 1 for _, _, epoch, _ in attempts) and declared == 0,
                f"{name}: expected one accepted first attempt per task")
        retained, stored = native(db), blobs(cas)
        again = json.loads(command(f"{name} exact resume", [flow, "resume", source, *storage],
                                   cwd, env))
        require(again == report and native(db) == retained and blobs(cas) == stored,
                f"{name}: exact resume repeated work or changed state")
        measured[name] = {"tasks": PLAN_TASKS, "elapsed_s": round(elapsed, 1),
                          "objects": len(stored)}

    # One more than the preview plan ceiling is refused before any state.
    cwd = root / "scale-over"
    cwd.mkdir()
    (cwd / "cas").mkdir(mode=0o700)
    source = cwd / "dag.py"
    source.write_text(fanout_source(PLAN_TASKS + 1), encoding="utf-8")
    for label, args in (("plan", [flow, "plan", source]),
                        ("run", [flow, "run", source, "--db", cwd / "run.sqlite",
                                 "--artifact-root", cwd / "cas"])):
        result = subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True,
                                timeout=60)
        require(result.returncode == 2 and not result.stdout.strip()
                and f"at most {PLAN_TASKS} tasks are supported" in result.stderr,
                f"{label}: oversized graph was not refused precisely: {result.stderr}")
    require(not list(cwd.glob("run.sqlite*")) and not list((cwd / "cas").iterdir()),
            "oversized graph refusal wrote state")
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
    return versions, measured
