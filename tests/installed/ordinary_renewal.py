"""Exercise real installed SQLite renewal past the native initial lease."""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep, time_ns

from local_preview import NO_VALUE, ROOT, check_report, command, require
from ordinary_objects import CODEC, CUSTOM, check_consumer, check_object, install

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


def now_ms():
    return time_ns() // 1_000_000


def facts(db):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        return (
            conn.execute(
                "SELECT id, epoch, state, deadline FROM attempt WHERE task = 'producer'"
            ).fetchall(),
            conn.execute("SELECT task, epoch FROM accepted ORDER BY task").fetchall(),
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
    cutoff = None if is_object else now_ms() + (45_000 if expires else 90_000)
    options = []
    if is_object:
        cas = cwd / "cas"
        cas.mkdir(mode=0o700)
        options = ["--artifact-root", cas]
    source.write_text(
        OBJECT.format(codec=CUSTOM) if is_object else SCALAR.format(cutoff=cutoff),
        encoding="utf-8",
    )
    marker = cwd / ("codec.entered" if is_object else "body.entered")
    run = [flow, "run", source, *storage, *options]
    with subprocess.Popen(run, cwd=cwd, env=env, stdout=subprocess.PIPE) as proc:
        try:
            wait_for(marker.exists, proc, "body/encoder entry", 8)
            initial, receipts, pin = facts(db)
            require(
                len(initial) == 1
                and initial[0][1:3] == (1, "dispatch")
                and not receipts
                and pin == cutoff,
                "missing initial native attempt or changed cutoff",
            )
            attempt, _, _, initial_end = initial[0]
            require(
                25_000 < initial_end - now_ms() <= 35_000
                and (cutoff is None or initial_end < cutoff),
                "did not observe the original 35-second lease",
            )
            wait_for(
                lambda: now_ms() > initial_end + 100, proc, "original lease expiry", 38
            )
            renewed, receipts, pin = facts(db)
            require(
                len(renewed) == 1
                and renewed[0][:3] == (attempt, 1, "dispatch")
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

    require(proc.returncode == (2 if expires else 0), "unexpected original runner exit")
    retained = facts(db)
    attempts, receipts, pin = retained
    require(
        len(attempts) == 1 and attempts[0][:2] == (attempt, 1) and pin == cutoff,
        "runner replaced its producer attempt or cutoff",
    )
    before_resume = command("passive inspect", [flow, "inspect", *storage], cwd, env)
    if expires:
        require(not receipts and now_ms() >= cutoff, "accepted work despite the cutoff")
        check_report(
            before_resume,
            {"producer": ("held", NO_VALUE), "consumer": ("blocked", NO_VALUE)},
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
        facts(db) == retained and marker.read_bytes() == b"entered\n",
        "resume modified retained state or reexecuted the producer/codec",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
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
            with ThreadPoolExecutor(max_workers=3) as pool:
                pending = [
                    pool.submit(journey, root, flow, env, kind)
                    for kind in ("scalar", "codec", "cutoff")
                ]
                for result in pending:
                    result.result()
    except (AssertionError, OSError, sqlite3.Error, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed ordinary renewal (SQLite): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary renewal (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
