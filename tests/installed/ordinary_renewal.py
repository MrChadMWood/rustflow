"""Exercise installed SQLite renewal and ordinary runner-loss recovery."""

import argparse
import json
import os
import select
import signal
import sqlite3
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep, time_ns

from local_preview import NO_VALUE, ROOT, check_report, command, require
from ordinary_objects import CODEC, CUSTOM, install
from ordinary_objects import check_consumer, check_object
from ordinary_resume import lose_runner

WAIT = '''\
from pathlib import Path
from time import monotonic, sleep


def barrier(name):
    with Path(name + ".entered").open("ab") as marker:
        marker.write(b"entered\\n")
    until = monotonic() + 80
    while not Path("release").exists():
        if monotonic() >= until:
            raise RuntimeError("test barrier not released")
        sleep(0.02)
'''

SCALAR = WAIT + '''\
from flow_sdk.local import task


@task(deadline_at_ms={cutoff})
def producer():
    barrier("body")
    return False


@task(inputs={{"value": "producer"}})
def consumer(value):
    assert value is False
    Path("consumer.entered").touch()
    return None
'''

OBJECT = '''\
from flow_sdk.local import task


@task(output_codec={codec!r})
def producer():
    from rf_object_fixture.model import Point
    return Point(-7, "original")


@task(inputs={{"value": "producer"}})
def consumer(value):
    from rf_object_fixture.model import Point
    assert type(value) is Point and (value.x, value.y) == (-7, "original")
    return 42
'''

LOSS = '''\
from os import getpid
from pathlib import Path
from time import monotonic, sleep, time_ns

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("ab") as f:
        f.write(b"once\\n")


@task
def a_seed():
    record("a_seed")
    return False


@task(inputs={{"flag": "a_seed"}}{producer_options})
def producer(flag):
    assert flag is False
    Path("body.pid").write_text(str(getpid()), encoding="ascii")
    record("producer")
    until = monotonic() + 65
    while not Path("release").exists():
        if monotonic() >= until:
            raise RuntimeError("test barrier not released")
        sleep(0.02)
    Path("return.ms").write_text(str(time_ns() // 1_000_000), encoding="ascii")
    record("late_return")
    return 99


@task(inputs={{"value": "producer"}})
def consumer(value):
    record("consumer")
    return value


@task(inputs={{"flag": "a_seed"}}{independent_options})
def z_independent(flag):
    record("z_independent")
    Path("independent.ms").write_text(str(time_ns() // 1_000_000), encoding="ascii")
    assert flag is False
    return 42
'''

LOSS_OPT_IN = ', loss_policy="retry_safe"'
LOSS_YAML_OPT_IN = "    loss_policy: retry_safe\n"
LOSS_YAML = """\
schema_version: 1
dag_id: loss
producers:
  a_seed:
    callable: tasks.a_seed
  producer:
    callable: tasks.producer
    inputs:
      flag: {task: a_seed, output: result}
{loss_policy}  consumer:
    callable: tasks.consumer
    inputs:
      value: {task: producer, output: result}
  z_independent:
    callable: tasks.z_independent
    inputs:
      flag: {task: a_seed, output: result}
"""


def loss_authoring(source, *, opted_in, yaml, cutoff=None):
    cutoff_arg = f", deadline_at_ms={cutoff}" if cutoff is not None else ""
    default = LOSS.format(producer_options="", independent_options=cutoff_arg)
    if yaml:
        body = "".join(
            line for line in default.splitlines(keepends=True)
            if not line.startswith(("@task", "from flow_sdk.local import task"))
        )
        source.write_text(body, encoding="utf-8")
        manifest = source.with_suffix(".yaml")
        template = LOSS_YAML
        if cutoff is not None:
            template += f"    deadline_at_ms: {cutoff}\n"
        default = template.replace("{loss_policy}", "")
        declared = template.replace("{loss_policy}", LOSS_YAML_OPT_IN)
        authoring_file, options = manifest, ["--yaml", manifest]
    else:
        declared = LOSS.format(producer_options=LOSS_OPT_IN, independent_options=cutoff_arg)
        authoring_file, options = source, []
    authored, changed = (declared, default) if opted_in else (default, declared)
    authoring_file.write_text(authored, encoding="utf-8")
    return authoring_file, authored, changed, options


def now_ms():
    return time_ns() // 1_000_000


# The execution engine leases for 15 s, renews at least every 2 s, never
# past the task's cutoff, and stops a body 200 ms before it. Scalar and
# custom-codec plans share it: renewal covers encoding as well as the body.
ENGINE_LEASE_MS = 15_000


def facts(db, engine=True):
    attempt = (
        "SELECT id, epoch, state, lease_until_ms FROM attempt WHERE task = 'producer'"
        if engine else "SELECT id, epoch, state, deadline FROM attempt WHERE task = 'producer'"
    )
    receipts = (
        "SELECT task, epoch FROM acceptance WHERE status = 'succeeded' ORDER BY task"
        if engine else "SELECT task, epoch FROM accepted ORDER BY task"
    )
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        return (
            conn.execute(attempt).fetchall(),
            conn.execute(receipts).fetchall(),
            conn.execute(
                "SELECT deadline_at_ms FROM invocation WHERE task = 'producer'"
            ).fetchone()[0],
        )


def wait_for(ready, proc, label, timeout):
    until = monotonic() + timeout
    while not ready():
        require(proc.poll() is None, f"runner exited before {label}")
        require(monotonic() < until, f"timed out waiting for {label}")
        sleep(0.02)


def journey(root, flow, env, kind):
    cwd = root / kind
    cwd.mkdir()
    db = cwd / "run.sqlite"
    storage = ["--db", db]
    source = cwd / "dag.py"
    is_object = kind == "codec"
    expires = kind == "cutoff"
    # The cutoff falls after the first lease, so renewal caps at it.
    cutoff = None if is_object else now_ms() + (20_000 if expires else 90_000)
    engine = True
    lease_ms, running = ENGINE_LEASE_MS, "running"
    options = []
    if is_object:
        cas = cwd / "cas"
        cas.mkdir(mode=0o700)
        # A custom codec runs project code when a value is read: the engine
        # runs it only under the trust policy.
        options = ["--artifact-root", cas, "--trust-codecs"]
    source.write_text(
        OBJECT.format(codec=CUSTOM) if is_object else SCALAR.format(cutoff=cutoff),
        encoding="utf-8",
    )
    marker = cwd / ("codec.entered" if is_object else "body.entered")
    run = [flow, "run", source, *storage, *options]
    with subprocess.Popen(run, cwd=cwd, env=env, stdout=subprocess.PIPE) as proc:
        try:
            wait_for(marker.exists, proc, "body/encoder entry", 8)
            initial, receipts, pin = facts(db, engine)
            require(
                len(initial) == 1
                and initial[0][1:3] == (1, running)
                and not receipts
                and pin == cutoff,
                "missing initial native attempt or changed cutoff",
            )
            attempt, _, _, initial_end = initial[0]
            require(
                lease_ms - 10_000 < initial_end - now_ms() <= lease_ms
                and (cutoff is None or initial_end < cutoff),
                f"did not observe the original {lease_ms // 1000}-second lease",
            )
            wait_for(
                lambda: now_ms() > initial_end + 100, proc, "original lease expiry",
                lease_ms // 1000 + 3,
            )
            renewed, receipts, pin = facts(db, engine)
            require(
                len(renewed) == 1
                and renewed[0][:3] == (attempt, 1, running)
                and renewed[0][3] > now_ms()
                and not receipts
                and pin == cutoff,
                "lease did not advance on the exact original attempt",
            )
            if expires:
                require(renewed[0][3] == cutoff, "renewal did not cap at the original cutoff")
                # Do not release this child: it would return if still allowed.
            else:
                (cwd / "release").touch()
            stdout, _ = proc.communicate(timeout=25)
        finally:
            if proc.poll() is None:
                (cwd / "release").touch()
                try:
                    proc.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.communicate()

    # The engine stops the body at its cutoff: the attempt fails (deadline),
    # a completed report with a non-success (exit 1).
    require(proc.returncode == (1 if expires else 0), "unexpected original runner exit")
    retained = facts(db, engine)
    attempts, receipts, pin = retained
    require(
        len(attempts) == 1 and attempts[0][:2] == (attempt, 1) and pin == cutoff,
        "runner replaced its producer attempt or cutoff",
    )
    before_resume = command("passive inspect", [flow, "inspect", *storage], cwd, env)
    if expires:
        # The body is stopped 200 ms before the cutoff (the engine's margin).
        require(not receipts and now_ms() >= cutoff - 200, "accepted work despite the cutoff")
        stopped = check_report(
            before_resume,
            {"producer": ("failed", NO_VALUE), "consumer": ("blocked", NO_VALUE)},
        )
        require(
            stopped["producer"].get("failure") == "deadline" and attempts[0][2] == "failed",
            f"the body was not stopped at its cutoff: {stopped} {attempts}",
        )
        require(
            not (cwd / "consumer.entered").exists(), "dependent executed after lease loss"
        )
    elif is_object:
        result = json.loads(stdout)["tasks"]
        check_object(result["producer"], CUSTOM, cas)
        check_consumer(result["consumer"])
    else:
        check_report(
            stdout, {"producer": ("succeeded", False), "consumer": ("succeeded", None)}
        )
    if not expires:
        require(receipts == [("consumer", 1), ("producer", 1)], "missing exact accepted receipts")
    after_resume = command(
        "resume exact run",
        [flow, "resume", source, *storage, *options],
        cwd,
        env,
        code=1 if expires else 0,
    )
    require(json.loads(after_resume) == json.loads(before_resume), "resume changed the result")
    require(
        facts(db, engine) == retained and marker.read_bytes() == b"entered\n",
        "resume modified retained state or reexecuted the producer/codec",
    )


def loss_facts(db):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        conn.execute("BEGIN")
        attempts = {}
        for task, *row in conn.execute(
            "SELECT task, id, epoch, deployment_incarnation, worker_incarnation, "
            "lease_until_ms, state FROM attempt"
        ):
            require(task not in attempts, f"unexpected second attempt for {task}")
            attempts[task] = tuple(row)
        conn.row_factory = sqlite3.Row
        receipts = {row["task"]: tuple(row) for row in conn.execute("SELECT * FROM acceptance")}
        pin = conn.execute(
            "SELECT deadline_at_ms FROM invocation WHERE task = 'producer'"
        ).fetchone()[0]
        return attempts, receipts, pin


def runner_loss(root, flow, env):
    cwd = root / "runner-loss"
    cwd.mkdir()
    source, db = cwd / "dag.py", cwd / "run.sqlite"
    cutoff = now_ms() + 50_000
    source.write_text(
        LOSS.format(producer_options=f", deadline_at_ms={cutoff}", independent_options=""),
        encoding="utf-8",
    )
    args = [source, "--db", db, "--workers", "1"]
    body_fd = None
    body_exit = select.poll()

    def effects(*names):
        require(
            {p.stem: p.read_bytes() for p in cwd.glob("*.effect")}
            == dict.fromkeys(names, b"once\n"),
            "unexpected or repeated ordinary task execution",
        )

    def before_kill():
        nonlocal body_fd, initial, renewed, receipts, initial_end
        # Pin the fixture's direct worker before the helper orphans it. On
        # failure, never signal anything other than this verified worker.
        pid = int((cwd / "body.pid").read_text(encoding="ascii"))
        fd = os.pidfd_open(pid)
        try:
            status = Path(f"/proc/{pid}/status").read_text()
            ppid = next(
                line.split()[1] for line in status.splitlines() if line.startswith("PPid:")
            )
            engine = Path(f"/proc/{ppid}/exe").resolve(strict=True)
            require(
                engine.name == "flow-local" and engine.is_relative_to(flow.parents[1]),
                "body is not a child of the fixture's installed engine",
            )
            body_exit.register(fd, select.POLLIN)
        except BaseException:
            os.close(fd)
            raise
        body_fd = fd

        initial, receipts, pin = loss_facts(db)
        require(
            initial.keys() == {"a_seed", "producer"} and receipts.keys() == {"a_seed"}
            and initial["producer"][1] == 1 and initial["producer"][-1] == "running"
            and pin == cutoff,
            "missing initial dispatch, seed receipt, or cutoff",
        )
        initial_end = initial["producer"][-2]
        require(
            5_000 < initial_end - now_ms() <= ENGINE_LEASE_MS and initial_end < cutoff,
            "did not observe the original 15-second lease",
        )
        until = monotonic() + 18
        while now_ms() <= initial_end + 100:
            require(monotonic() < until, "timed out waiting past initial lease")
            require(not body_exit.poll(20), "producer exited before runner loss")
        renewed, accepted, pin = loss_facts(db)
        require(
            renewed.keys() == initial.keys() and renewed["a_seed"] == initial["a_seed"]
            and renewed["producer"][:-2] == initial["producer"][:-2]
            and renewed["producer"][-1] == "running"
            and initial_end < renewed["producer"][-2] < cutoff
            and accepted == receipts and pin == cutoff and now_ms() < cutoff - 20_000,
            "original dispatch did not renew under the original cutoff with time to reopen",
        )
        effects("a_seed", "producer")

    initial = renewed = receipts = initial_end = None
    try:
        # Reuse the ordinary restart helper's PID-pinned SIGKILL of just the
        # native coordinator, without cancelling or otherwise writing SQLite.
        lose_runner([flow, "run", *args], cwd, env, flow, before_kill, held_task="producer")
        require(body_exit.poll(5000), "released fixture worker did not exit")
    finally:
        if body_fd is not None:
            try:
                if not body_exit.poll(5000):
                    try:
                        signal.pidfd_send_signal(body_fd, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    require(body_exit.poll(5000), "owned worker did not exit after SIGKILL")
            finally:
                os.close(body_fd)

    def marker_time(name):
        return int((cwd / name).read_text(encoding="ascii"))

    returned_at = marker_time("return.ms")
    require(initial_end < returned_at < cutoff, "late return missed the renewed lease window")
    # The last renewal before the kill is the lease the restart waits out.
    lost = loss_facts(db)
    lease_end = lost[0]["producer"][-2]
    require(
        lost[0].keys() == renewed.keys() and lost[0]["a_seed"] == renewed["a_seed"]
        and lost[0]["producer"][:-2] == renewed["producer"][:-2]
        and lost[0]["producer"][-1] == "running"
        and renewed["producer"][-2] <= lease_end < cutoff,
        "loss or late return changed native dispatch",
    )
    before = (lost[0], receipts, cutoff)
    require(loss_facts(db) == before, "loss or late return changed native dispatch/receipts")
    effects("a_seed", "producer", "late_return")

    inspect = [flow, "inspect", "--db", db]
    pending = ("pending", NO_VALUE)
    seed = ("succeeded", False)
    check_report(
        command("inspect loss before cutoff", inspect, cwd, env),
        {"a_seed": seed, "producer": pending, "consumer": pending, "z_independent": pending},
    )
    require(loss_facts(db) == before, "passive reopen changed native state")
    reopened_at = now_ms()
    require(reopened_at < cutoff, "resume did not start before the original cutoff")
    expected = {
        "a_seed": seed,
        "producer": ("held", NO_VALUE),
        "consumer": ("blocked", NO_VALUE),
        "z_independent": ("succeeded", 42),
    }
    resume = [flow, "resume", *args]
    finished = check_report(
        command("resume across original cutoff", resume, cwd, env, code=1), expected
    )
    settled_at = now_ms()
    independent_at = marker_time("independent.ms")
    # The engine holds the lost attempt once its last lease ends, before the
    # cutoff (the old route renewed to the cutoff and held there).
    require(
        reopened_at <= independent_at < cutoff and lease_end <= settled_at,
        "independent body did not run before the original cutoff or hold settled early",
    )
    final = loss_facts(db)
    attempts, accepted, pin = final
    require(
        attempts.keys() == renewed.keys() | {"z_independent"}
        and attempts["producer"][:-2] == renewed["producer"][:-2]
        and attempts["producer"][-1] == "held"
        and attempts["a_seed"] == renewed["a_seed"]
        and attempts["z_independent"][1] == 1
        and attempts["z_independent"][-1] == "succeeded"
        and accepted.keys() == receipts.keys() | {"z_independent"}
        and accepted["a_seed"] == receipts["a_seed"] and pin == cutoff,
        "reopen replaced the original fence/receipt/cutoff or admitted the wrong frontier",
    )
    retained = check_report(command("inspect retained results", inspect, cwd, env), expected)
    replayed = check_report(command("resume retained results", resume, cwd, env, code=1), expected)
    require(
        retained == replayed == finished and loss_facts(db) == final,
        "retained result or hold changed on repeat reopen",
    )
    effects("a_seed", "producer", "late_return", "z_independent")
    print(
        f"runner-loss epoch=1 initial_end_ms={initial_end} renewed_end_ms={lease_end} "
        f"late_return_ms={returned_at} reopen_ms={reopened_at} independent_ms={independent_at} "
        f"settled_ms={settled_at}"
    )


def retry_safe_runner_loss(root, flow, env, *, yaml=False):
    cwd = root / "retry-safe-loss"
    cwd.mkdir()
    source, db = cwd / "dag.py", cwd / "run.sqlite"
    cutoff = now_ms() + 90_000
    authoring_file, authored, changed, options = loss_authoring(
        source, opted_in=True, yaml=yaml, cutoff=cutoff,
    )
    storage = ["--db", db]
    args = [source, *storage, "--workers", "1", *options]
    inspect = [flow, "inspect", *storage]
    resume = [flow, "resume", *args]

    def snapshot():
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
            conn.execute("BEGIN")
            return (
                conn.execute(
                    "SELECT id, epoch, deployment, worker, deadline, state FROM attempt "
                    "WHERE task = 'producer' ORDER BY epoch"
                ).fetchall(),
                dict(conn.execute(
                    "SELECT task, commit_id FROM accepted ORDER BY task"
                ).fetchall()),
                conn.execute(
                    "SELECT task, revision, retry_safe, deadline_at_ms FROM invocation "
                    "WHERE task IN ('producer', 'z_independent') ORDER BY task"
                ).fetchall(),
            )

    lost = None

    def before_kill():
        nonlocal lost
        lost = snapshot()
        attempts, accepted, pins = lost
        require(
            len(attempts) == 1 and attempts[0][1] == 1 and attempts[0][-1] == "dispatch"
            and accepted.keys() == {"a_seed"} and len(pins) == 2
            and pins[0][2:] == (1, None) and pins[1][2:] == (0, cutoff),
            "missing the original running attempt or its loss-policy/cutoff pin",
        )

    lose_runner([flow, "run", *args], cwd, env, flow, before_kill, held_task="producer")
    first, accepted, pin = lost
    original = first[0]
    require(snapshot() == lost, "orphan return changed native state")
    pending = ("pending", NO_VALUE)
    check_report(
        command("inspect lost retry-safe runner", inspect, cwd, env),
        {"a_seed": ("succeeded", False), "producer": pending,
         "consumer": pending, "z_independent": pending},
    )
    # Same body, dependencies and deadline, but no longer the original policy.
    authoring_file.write_text(changed, encoding="utf-8")
    command("refuse changed loss policy", resume, cwd, env, code=2)
    require(snapshot() == lost, "changed policy altered the original attempt")
    authoring_file.write_text(authored, encoding="utf-8")
    require(now_ms() < original[-2] < cutoff, "resume missed the original live lease")

    expected = {
        "a_seed": ("succeeded", False), "producer": ("succeeded", 99),
        "consumer": ("succeeded", 99), "z_independent": ("succeeded", 42),
    }
    final_report = check_report(command("resume retry-safe loss", resume, cwd, env), expected)
    retained = snapshot()
    attempts, commits, renewed_pin = retained
    require(
        len(attempts) == 2 and attempts[0] == (*original[:-1], "expired")
        and attempts[1][0] != original[0] and attempts[1][1:3] == (2, original[2])
        and attempts[1][3] != original[3] and attempts[1][-1] == "accepted"
        and renewed_pin == pin
        and commits.keys() == expected.keys() and commits["a_seed"] == accepted["a_seed"],
        "resume did not fence the original and accept epoch two under the original plan",
    )
    returned_at = int((cwd / "return.ms").read_text(encoding="ascii"))
    require(original[-2] <= returned_at < cutoff, "replacement ran before original lease expiry")
    require(
        check_report(command("inspect recovered retry-safe run", inspect, cwd, env), expected)
        == check_report(command("reopen recovered retry-safe run", resume, cwd, env), expected)
        == final_report and snapshot() == retained,
        "reopen changed accepted results",
    )
    require(
        {p.stem: p.read_bytes() for p in cwd.glob("*.effect")}
        == {
            "a_seed": b"once\n", "producer": b"once\n" * 2, "late_return": b"once\n" * 2,
            "consumer": b"once\n", "z_independent": b"once\n",
        },
        "unrelated tasks or the recovered producer ran an unexpected number of times",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    lanes = parser.add_mutually_exclusive_group()
    lanes.add_argument(
        "--runner-loss", action="store_true", help="run the SQLite runner-loss case only"
    )
    lanes.add_argument(
        "--retry-safe-loss", action="store_true", help="run only the opted-in runner-loss case"
    )
    lanes.add_argument(
        "--yaml-retry-safe-loss", action="store_true", help="declare the retry-safe runner-loss case in YAML"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use Linux CPython compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-renew-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {"PATH": os.defpath, "HOME": temp, "TMPDIR": temp, "LANG": "C.UTF-8"}
            codec = WAIT + CODEC.replace(
                '    probe("encode")', '    barrier("codec")\n    probe("encode")'
            )
            flow, _ = install(root, wheel, env, codec_source=codec)
            if args.runner_loss:
                runner_loss(root, flow, env)
            elif args.retry_safe_loss or args.yaml_retry_safe_loss:
                retry_safe_runner_loss(root, flow, env, yaml=args.yaml_retry_safe_loss)
            else:
                with ThreadPoolExecutor(max_workers=4) as pool:
                    pending = [
                        pool.submit(journey, root, flow, env, kind)
                        for kind in ("scalar", "codec", "cutoff")
                    ]
                    pending.append(pool.submit(retry_safe_runner_loss, root, flow, env))
                    for result in pending:
                        result.result()
    except (AssertionError, OSError, sqlite3.Error, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed ordinary renewal (SQLite): {error}", file=sys.stderr)
        return 1
    if args.yaml_retry_safe_loss:
        lane = " YAML retry-safe loss"
    else:
        lane = " runner loss" if args.runner_loss else " retry-safe loss" if args.retry_safe_loss else ""
    print(f"PASS installed ordinary renewal{lane} (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
