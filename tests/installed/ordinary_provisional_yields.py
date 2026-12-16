"""Run an ordinary SQLite materialization whose byte outputs are provisional."""

import argparse
import json
from pathlib import Path
import tempfile

from local_preview import ROOT, require
from postgres_preview import Journey


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide an external wheel")
    fixture = (ROOT / "crates/flow-cli/tests/fixtures/semantic_yield.py").read_text()
    with tempfile.TemporaryDirectory(prefix="rf-yield-") as temp:
        journey = Journey(Path(temp), None)
        journey.install(wheel)
        for mode in ("raises", "incomplete", "duplicate", "success"):
            root = journey.root / mode
            root.mkdir(mode=0o700)
            source = root / "dag.py"
            source.write_text(fixture.replace('"FIXTURE_ROOT"', json.dumps(str(root))))
            cas = root / "cas"
            cas.mkdir(mode=0o700)
            db = root / "tasks.sqlite"
            success = mode == "success"
            output = journey.command(
                f"materialize provisional outputs: {mode}",
                [journey.flow, "materialize", source, "--db", db, "--artifact-root", cas],
                code=0 if success else 1,
            )
            report = json.loads(output)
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
                    [journey.flow, "inspect-materialization", asset, "--db", db],
                ))
                require(inspected["status"] == ("succeeded" if success else "failed"),
                        "passive inspection changed the outcome")
    print(f"PASS installed ordinary provisional yields: {wheel}")


if __name__ == "__main__":
    main()
