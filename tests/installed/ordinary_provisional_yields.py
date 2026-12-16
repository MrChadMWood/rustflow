"""Run an ordinary materialization whose byte outputs are provisional."""

import argparse
from contextlib import nullcontext
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

from local_preview import ROOT, require
from ordinary_resume import wait_for
from postgres_preview import Journey


def observe_postgres(journey, root, db, argv, success):
    env = journey.flow_env(db)
    with subprocess.Popen(
        argv, cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    ) as runner:
        try:
            wait_for(root / "emitted", runner)
            observed = journey.sql(db, """
                SELECT
                    (SELECT count(*) FROM flow_native_v1.attempt WHERE task = 'producer'),
                    (SELECT count(*) FROM flow_native_v1.attempt WHERE task = 'follower'),
                    (SELECT count(*) FROM flow_native_v1.acceptance),
                    (SELECT count(*) FROM flow_native_v1.outcome_outbox)
            """).strip()
            require(observed == "1|0|0|0" and not list((root / "cas").rglob("blob-*")),
                    "bytes or receipts escaped before terminal success")
            (root / "release").touch()
            output, diagnostic = runner.communicate(timeout=30)
            require(runner.returncode == int(not success) and not diagnostic,
                    "wrong provisional materialization exit or unexpected diagnostic")
            return json.loads(output)
        finally:
            if runner.poll() is None:
                runner.kill()


def exercise(journey, fixture, postgres):
    for mode in ("raises", "incomplete", "duplicate", "success"):
        root = journey.root / mode
        root.mkdir(mode=0o700)
        source = root / "dag.py"
        source.write_text(fixture.replace('"FIXTURE_ROOT"', json.dumps(str(root))).replace(
            '"FIXTURE_BACKEND"', '"postgres"' if postgres else '"sqlite"',
        ))
        cas = root / "cas"
        cas.mkdir(mode=0o700)
        db = f"yield_{mode}" if postgres else root / "tasks.sqlite"
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {db}")
        backend = ["--postgres"] if postgres else ["--db", db]
        env = journey.flow_env(db) if postgres else journey.env
        success = mode == "success"
        argv = [journey.flow, "materialize", source, *backend, "--artifact-root", cas]
        if postgres and mode != "duplicate":
            report = observe_postgres(journey, root, db, argv, success)
        else:
            report = json.loads(journey.command(
                f"materialize provisional outputs: {mode}", argv, env=env,
                code=int(not success),
            ))
        trace = (root / "trace").read_text().splitlines()
        require(trace[0] == "producer entered", "producer did not run")
        if mode in ("raises", "success"):
            require("nothing accepted before terminal" in trace,
                    "fixture did not inspect live provisional output")
        if success:
            require(report["producer"]["materializations"].keys() == {"ns:a", "ns:b"}
                    and report["downstream"]["follower"] == {"status": "succeeded", "value": False},
                    "normal exhaustion did not accept both outputs before the follower")
        else:
            require(report["producer"]["status"] == "failed"
                    and "materializations" not in report["producer"]
                    and report["downstream"]["follower"] == {"status": "blocked"}
                    and not list(cas.rglob("blob-*")),
                    "an incomplete generator published bytes or released a follower")
            if mode == "raises":
                require(trace[-1] == "raise after both yields", "external effect missing")
        source.unlink()
        cas.rename(root / "cas-offline")
        for asset in ("ns:a", "ns:b"):
            inspected = json.loads(journey.command(
                "passive per-asset inspection",
                [journey.flow, "inspect-materialization", asset, *backend], env=env,
            ))
            require(inspected["status"] == ("succeeded" if success else "failed"),
                    "passive inspection changed the outcome")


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
    fixture = (ROOT / "crates/flow-cli/tests/fixtures/semantic_yield.py").read_text()
    with tempfile.TemporaryDirectory(prefix="rf-yield-") as temp:
        journey = Journey(Path(temp), docker)
        journey.install(wheel)
        server = journey.server(args.image, expected_major=16) if args.postgres else nullcontext()
        with server:
            exercise(journey, fixture, args.postgres)
    print(f"PASS installed ordinary provisional yields ({'PostgreSQL' if args.postgres else 'SQLite'}): {wheel}")


if __name__ == "__main__":
    main()
