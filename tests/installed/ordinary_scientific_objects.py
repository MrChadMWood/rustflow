"""Test trusted scientific return-to-argument handoff and exact SQLite resume."""

import argparse
import hashlib
import json
import os
import shlex
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from textwrap import dedent, indent

from local_preview import ROOT, command, require
from ordinary_rerun import check_effects, facts

DAG = """\
from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task(output_codec="pickle")
def producer():
    record("producer")
    assert not Path("producer-unavailable").exists(), "producer must not run on resume"
{produce}


@task(inputs={{"value": "producer"}})
def consumer(value):
    record("consumer")
{consume}
    return True
"""

CASES = {
    "numpy": (
        """
        import numpy as np

        values = np.arange(2**53 + 1, 2**53 + 1 + 262144, dtype=np.int64)
        values[1::2] *= -1
        return values.reshape(2, 131072)[:, 1::2]
        """,
        """
        import numpy as np

        assert type(value) is np.ndarray
        assert value.shape == (2, 65536) and value.dtype == np.dtype("int64")
        expected = -np.arange(2**53 + 2, 2**53 + 2 + 262144, 2, dtype=np.int64)
        np.testing.assert_array_equal(value, expected.reshape(2, 65536))
        """,
    ),
    "pandas": (
        """
        import pandas as pd

        return pd.DataFrame(
            {
                "count": pd.array([2**53 + 1, None, -9], dtype="Int64"),
                "when": pd.to_datetime(
                    ["2025-01-15 12:00:00.000000123", None,
                     "2025-07-15 12:30:00.000000789"], utc=True
                ).tz_convert("America/New_York").as_unit("ns"),
            },
            index=pd.Index([30, 10, 20], dtype="int64", name="sample"),
        )
        """,
        """
        import pandas as pd

        assert type(value) is pd.DataFrame
        assert list(value.columns) == ["count", "when"]
        pd.testing.assert_index_equal(
            value.index, pd.Index([30, 10, 20], dtype="int64", name="sample"), exact=True
        )
        assert value["count"].dtype == pd.Int64Dtype()
        assert value["count"].isna().tolist() == [False, True, False]
        assert value["count"].dropna().tolist() == [9007199254740993, -9]
        when = value["when"]
        assert when.dtype == pd.DatetimeTZDtype(unit="ns", tz="America/New_York")
        assert when.isna().tolist() == [False, True, False]
        present = when.dropna().dt
        assert present.nanosecond.tolist() == [123, 789]
        assert present.strftime("%Y-%m-%dT%H:%M:%S%z").tolist() == [
            "2025-01-15T07:00:00-0500", "2025-07-15T08:30:00-0400",
        ]
        """,
    ),
    "polars": (
        """
        import polars as pl

        return pl.DataFrame({
            "count": pl.Series([2**53 + 1, None, -9], dtype=pl.Int64),
            "label": pl.Series(["winter", "", None], dtype=pl.String),
            "when": pl.Series([
                "2025-01-15T12:00:00.000000123Z", "2025-07-15T12:30:00.000000789Z", None,
            ]).str.to_datetime(time_unit="ns").dt.convert_time_zone("America/New_York"),
        })
        """,
        """
        import polars as pl

        assert type(value) is pl.DataFrame
        assert list(value.schema.items()) == [
            ("count", pl.Int64), ("label", pl.String),
            ("when", pl.Datetime("ns", "America/New_York")),
        ]
        assert value["count"].to_list() == [9007199254740993, None, -9]
        assert value["label"].to_list() == ["winter", "", None]
        when = value["when"]
        # Python datetime has only microsecond precision; compare the stored ns ticks.
        assert when.cast(pl.Int64).to_list() == [
            1736942400000000123, 1752582600000000789, None,
        ]
        assert when.dt.strftime("%Y-%m-%dT%H:%M:%S%z").to_list() == [
            "2025-01-15T07:00:00-0500", "2025-07-15T08:30:00-0400", None,
        ]
        """,
    ),
}

DEFAULT_CASES = ("numpy", "pandas")


def environment(root, cases):
    venv = Path(sys.prefix).resolve()
    bin_dir = venv / "bin"
    flow = bin_dir / "flow"
    require(not venv.is_relative_to(ROOT), "provision the venv outside this checkout")
    require(flow.is_file(), "install the composed RustFlow wheel in the venv first")
    env = {
        "PATH": os.pathsep.join((str(bin_dir), os.defpath)),
        "HOME": str(root),
        "TMPDIR": str(root),
        "LANG": "C.UTF-8",
    }
    versions = command(
        "check installed SDK and science dependencies",
        [
            sys.executable,
            "-I",
            "-c",
            dedent(
                """\
                import importlib
                from importlib.metadata import version
                from pathlib import Path
                import platform
                import sys

                prefix = Path(sys.prefix).resolve()
                print(f"CPython {platform.python_version()}")
                packages = [("flow_sdk", "rustflow-local-preview")]
                packages.extend((name, name) for name in sys.argv[1:])
                for name, distribution in packages:
                    module = importlib.import_module(name)
                    if not Path(module.__file__).resolve().is_relative_to(prefix):
                        raise RuntimeError(f"{name} is not installed in the test venv")
                    print(f"{distribution} {version(distribution)}")
                """
            ),
            *cases,
        ],
        root,
        env,
    )
    print(f"Installed: {', '.join(versions.splitlines())}", flush=True)
    return flow, env


def check_journey(root, flow, name, env, *, placed=False):
    root.mkdir()
    produce, consume = (
        indent(dedent(body).strip("\n"), "    ") for body in CASES[name]
    )
    source = root / "dag.py"
    source.write_text(DAG.format(produce=produce, consume=consume), encoding="utf-8")
    db = root / "run.sqlite"
    cas = root / "cas"
    cas.mkdir(mode=0o700)
    storage = ["--db", db, "--artifact-root", cas]
    run_options = ["--workers", "1", "--max-attempts", "1"]
    resume_options = ["--workers", "1"]
    if placed:
        policy_path = root / "placement.json"
        policy = {
            "groups": {"encode": {"tasks": ["producer"]}, "decode": {"tasks": ["consumer"]}},
            "group_routes": {"encode": ["writer"], "decode": ["reader"]},
            "profiles": {"writer": {}, "reader": {"online": False}},
            "retain_offline": True,
        }
        policy_path.write_text(json.dumps(policy), encoding="utf-8")
        run_options = resume_options = ["--placement", policy_path]

    def invoke(action, args, code=0, *, placement_revision=None):
        print(f"{name} {action}: {shlex.join(map(str, [flow, *args]))}", flush=True)
        report = json.loads(
            command(f"{name} {action}", [flow, *args], root, env, code=code)
        )
        fields = {"version", "tasks"}
        if placement_revision is not None:
            fields.add("placement_revision")
            require(report.get("placement_revision") == placement_revision,
                    "wrong placement revision")
        require(
            report.keys() == fields
            and type(report["version"]) is int
            and report["version"] == 1,
            "wrong report envelope",
        )
        require(
            report["tasks"].keys() == {"producer", "consumer"}, "wrong report tasks"
        )
        return report

    stopped = invoke(
        "offline consumer" if placed else "one attempt",
        ["run", source, *storage, *run_options],
        code=1,
        placement_revision=1 if placed else None,
    )
    first = stopped["tasks"]
    check_effects(root, {"producer": 1})
    require(
        first["consumer"] == {"status": "pending"}, "consumer did not remain pending"
    )
    producer = first["producer"]
    require(
        producer.keys() == {"status", "worker", "object"}
        and producer["status"] == "succeeded",
        "producer did not accept a managed object",
    )
    obj = producer["object"]
    require(
        obj.keys() == {"codec", "artifact"}
        and obj["codec"]
        == {
            "id": "pickle",
            "version": 1,
            "max_bytes": 16 * 1024 * 1024,
        },
        "producer did not retain the explicit pickle contract",
    )
    # Check that the reference pins the stored bytes without decoding them here.
    [blob] = cas.glob("*/blob-*")
    data = blob.read_bytes()
    if name == "numpy":
        # This payload cannot fit even in the 512 KiB worker request frame.
        require(len(data) > 512 * 1024, "scientific payload did not exceed the control frame")
    digest = hashlib.sha256(data).hexdigest()
    require(
        data
        and blob.name == f"blob-{digest}"
        and obj["artifact"]
        == {
            "format": "artifact-ref-v1",
            "backend": "local",
            "workspace_id": blob.parent.name,
            "blob_digest": f"sha256:{digest}",
            "byte_count": str(len(data)),
        },
        "producer did not pin the managed bytes",
    )
    identity, run, revision, receipts = facts(db)
    require(
        receipts.keys() == {"producer"}, "expected just the original producer receipt"
    )
    if placed:
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as connection:
            require(connection.execute("SELECT task, epoch FROM invocation ORDER BY task").fetchall()
                    == [("consumer", 0), ("producer", 1)], "offline consumer acquired an attempt")
            require(connection.execute("SELECT logical_id FROM worker").fetchall() == [("writer",)],
                    "offline reader was registered")
        policy.pop("retain_offline")
        policy["expected_revision"] = 1
        policy["group_routes"]["decode"] = ["replacement"]
        policy["profiles"] = {"writer": {}, "replacement": {}}
        policy_path.write_text(json.dumps(policy), encoding="utf-8")

    # A new CLI process must use the accepted predecessor, not recompute it.
    (root / "producer-unavailable").touch()
    final_placement = 2 if placed else None
    finished = invoke("exact resume", ["resume", source, *storage, *resume_options],
                      placement_revision=final_placement)
    final = finished["tasks"]
    require(
        final["producer"] == producer, "resume replaced the producer's accepted object"
    )
    consumer = final["consumer"]
    require(
        consumer.keys() == {"status", "worker", "value"}
        and consumer["value"] is True
        and consumer["status"] == "succeeded",
        "consumer did not verify the exact scientific object",
    )
    end_identity, end_run, end_revision, end_receipts = facts(db)
    require(
        (end_identity, end_run, end_revision) == (identity, run, revision)
        and end_receipts.keys() == {"producer", "consumer"}
        and end_receipts["producer"] == receipts["producer"],
        "resume did not preserve the original run and producer receipt",
    )
    if placed:
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as connection:
            claims = connection.execute(
                "SELECT a.task, a.epoch, a.placement_revision, w.logical_id "
                "FROM attempt a JOIN worker w ON a.worker = w.incarnation ORDER BY a.task"
            ).fetchall()
        require(claims == [("consumer", 1, 2, "replacement"), ("producer", 1, 1, "writer")],
                "replacement did not preserve exact worker admissions")
    check_effects(root, {"producer": 1, "consumer": 1})
    require(
        invoke("reopen", ["inspect", "--db", db], placement_revision=final_placement) == finished,
        "reopened report changed",
    )
    print(f"PASS {name}: exact SQLite resume preserved the scientific object")


def provisioned(wheel, wheelhouse, cases, placed):
    """Run each case in its own fresh venv provisioned offline from the hash locks.

    Follows the documented lane procedure: the wheel alone without dependencies,
    then the case's stock wheels from ``wheelhouse`` with ``--require-hashes``.
    """
    abi = f"cp{sys.version_info.major}{sys.version_info.minor}"
    for name in cases:
        lock = "polars" if name == "polars" else f"{abi}_{name}"
        requirements = Path(__file__).resolve().with_name(
            f"ordinary_scientific_{lock}_requirements.txt")
        require(requirements.is_file(), f"no scientific lock for {lock}")
        with tempfile.TemporaryDirectory(prefix="rf-scientific-venv-") as temp:
            venv = Path(temp).resolve() / "venv"
            require(not venv.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            subprocess.run([sys.executable, "-I", "-B", "-m", "venv", venv], check=True)
            python = venv / "bin" / "python"
            env = {**os.environ, "PIP_CONFIG_FILE": os.devnull}
            pip = [python, "-I", "-B", "-m", "pip", "--isolated", "--disable-pip-version-check"]
            offline = ["install", "--quiet", "--no-index", "--no-cache-dir", "--only-binary=:all:"]
            subprocess.run([*pip, *offline, "--no-deps", wheel], check=True, env=env)
            subprocess.run([*pip, *offline, "--find-links", wheelhouse, "--require-hashes",
                            "-r", requirements], check=True, env=env)
            subprocess.run([*pip, "check"], check=True, env=env)
            print(f"Provisioned {name} ({lock}) offline from {wheelhouse}", flush=True)
            code = subprocess.run(
                [python, "-E", "-s", "-B", Path(__file__).resolve(), "--case", name,
                 *(["--placed"] if placed else [])],
                check=False, env=env,
            ).returncode
            if code:
                return code
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--case",
        choices=CASES,
        action="append",
        help="run the selected library (repeatable; default: NumPy and pandas)",
    )
    parser.add_argument("--placed", action="store_true",
                        help="resume the original object in a replacement worker slot")
    parser.add_argument(
        "--provision", nargs=2, type=Path, metavar=("WHEEL", "WHEELHOUSE"),
        help="create a fresh venv from this interpreter, install only the wheel and the "
             "selected libraries from a local wheelhouse (no index), then run there",
    )
    args = parser.parse_args()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    cases = list(dict.fromkeys(args.case or DEFAULT_CASES))
    if args.provision:
        wheel, wheelhouse = (path.resolve() for path in args.provision)
        if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
            parser.error("provide an existing .whl outside this checkout")
        if not wheelhouse.is_dir() or wheelhouse.is_relative_to(ROOT):
            parser.error("provide a local wheelhouse directory outside this checkout")
        return provisioned(wheel, wheelhouse, cases, args.placed)
    if sys.prefix == sys.base_prefix:
        parser.error("run with the Python interpreter from a fresh installed venv")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-scientific-objects-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            flow, env = environment(root, cases)
            for name in cases:
                check_journey(root / name, flow, name, env, placed=args.placed)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(
            f"FAIL installed ordinary scientific objects ({', '.join(cases)}): {error}",
            file=sys.stderr,
        )
        return 1
    print(f"PASS installed ordinary scientific objects ({', '.join(cases)})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
