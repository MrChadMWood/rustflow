"""Materialize a yielding producer whose outputs stay provisional until it ends.

`rflow materialize` runs a ``semantic_yield="bytes_v1"`` producer of two
assets and its control-only follower on the execution engine, on SQLite or
(with --postgres) a disposable PostgreSQL 16.4. While the generator is still
live after both yields, the journey reads the store: no acceptance, output
or materialization is there yet. Only a generator that ends normally after
yielding each declared key once records both assets and releases the
follower; one that raises after yielding the first key (its external write
stays), raises after both yields, stops before the second key or yields a
key twice fails without a materialization, and the follower is
upstream_failed. Passive inspection reads the same outcome with the source
removed.
"""

import argparse
from contextlib import closing, nullcontext
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile

from local_preview import ROOT, require
from ordinary_resume import wait_for
from postgres_preview import Journey

SOURCE = '''\
import os
from pathlib import Path

from rflow.local import task


def mark(event):
    with Path("trace").open("a", encoding="ascii") as file:
        file.write(event + "\\n")


@task(assets=["ns:a", "ns:b"], semantic_yield="bytes_v1")
def producer():
    mode = Path("mode").read_text()
    mark("producer entered")
    yield "ns:a", b"a"
    if mode == "partial":
        # An external effect after the first yield stays visible.
        mark("external effect after ns:a")
        raise RuntimeError("private semantic yield exception after ns:a")
    if mode == "duplicate":
        yield "ns:a", b"a"
    if mode != "incomplete":
        yield "ns:b", b"b"
    # The journey reads the store while the generator is still live, then
    # releases it through the FIFO (an open for reading waits for it).
    Path("emitted").write_bytes(b"once\\n")
    with open("release", "rb") as release:
        release.read()
    mark("released")
    if mode == "raises":
        mark("raise after both yields")
        raise RuntimeError("private semantic yield exception after both records")
    # The generator's return value is not a yielded record.
    return {"ns:a": b"not accepted"}


@task(after=["producer"])
def follower():
    mark("follower ran")
    return False
'''

SCHEMA = "flow_native_v2"
WRITTEN = ("acceptance", "output", "materialization")


def exercise(journey, postgres):
    for mode in ("partial", "raises", "incomplete", "duplicate", "success"):
        root = journey.root / mode
        root.mkdir(mode=0o700)
        source = root / "dag.py"
        source.write_text(SOURCE, encoding="utf-8")
        (root / "mode").write_text(mode, encoding="ascii")
        os.mkfifo(root / "release", 0o600)
        db = f"yield_{mode}" if postgres else root / "tasks.sqlite"
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {db}")
        backend = ["--postgres"] if postgres else ["--db", str(db)]
        env = journey.flow_env(db) if postgres else journey.env

        def counts():
            if postgres:
                return tuple(int(journey.sql(db, f"SELECT count(*) FROM {SCHEMA}.{table}"))
                             for table in WRITTEN)
            with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
                return tuple(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                             for table in WRITTEN)

        success = mode == "success"
        argv = [journey.flow, "materialize", source, *backend]
        with subprocess.Popen(argv, cwd=root, env=env, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE) as runner:
            try:
                if mode not in ("partial", "duplicate"):
                    wait_for(root / "emitted", runner)
                    require(counts() == (0, 0, 0),
                            f"{mode}: outputs escaped before terminal success: {counts()}")
                    with open(root / "release", "wb"):
                        pass
                output, diagnostic = runner.communicate()
            finally:
                if runner.poll() is None:
                    runner.kill()
                    runner.communicate()
        require(runner.returncode == int(not success),
                f"{mode}: exit {runner.returncode}: {diagnostic.decode(errors='replace')}")
        report = json.loads(output)
        tasks = report["tasks"]
        trace = (root / "trace").read_text().splitlines()
        require(report["route"] == "engine" and trace[0] == "producer entered",
                f"{mode}: producer did not run on the engine")
        if success:
            recorded = tasks["producer"].get("materializations", {})
            require(recorded.keys() == {"ns:a", "ns:b"}
                    and all(row["coverage"] == "value" for row in recorded.values())
                    and tasks["follower"]["state"] == "succeeded"
                    and tasks["follower"]["value"] is False
                    and trace[-1] == "follower ran",
                    f"normal exhaustion did not record both outputs before the follower: {report}")
        else:
            require(tasks["producer"]["state"] == "failed"
                    and not tasks["producer"].get("materializations")
                    and tasks["follower"]["state"] == "upstream_failed"
                    and "follower ran" not in trace
                    and counts()[2] == 0,
                    f"{mode}: an incomplete generator recorded outputs or released a follower: "
                    f"{report}")
            if mode == "raises":
                require(trace[-1] == "raise after both yields", "external effect missing")
            if mode == "partial":
                require(trace[-1] == "external effect after ns:a", "external effect missing")
        source.unlink()
        for asset in ("ns:a", "ns:b"):
            inspected = json.loads(journey.command(
                "passive per-asset inspection",
                [journey.flow, "inspect-materialization", asset, *backend], env=env,
                code=0 if success else 1,
            ))
            found = inspected["materialization"]
            require((found is not None) is success
                    and (not success or found["digest"] == recorded[asset]["digest"]),
                    f"{mode}: passive inspection differs from the run: {inspected}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--image", default="postgres:16.4")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide an external wheel")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("PostgreSQL requires Docker with a cached image")
    with tempfile.TemporaryDirectory(prefix="rf-yield-") as temp:
        journey = Journey(Path(temp), docker)
        journey.install(wheel)
        server = journey.server(args.image, expected_major=16) if args.postgres else nullcontext()
        with server:
            exercise(journey, args.postgres)
    print(f"PASS installed ordinary provisional yields ({'PostgreSQL' if args.postgres else 'SQLite'}): {wheel}")


if __name__ == "__main__":
    main()
