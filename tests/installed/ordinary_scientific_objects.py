"""Test trusted scientific return-to-argument handoff and exact SQLite resume.

Every NumPy, pandas and Polars value encodes above the 512 KiB worker control
frame. ``--yaml`` declares the same graph in YAML (plan equality with the
decorated Python source is asserted first); ``--postgres-s3`` (see
ordinary_scientific_s3_objects.py) exchanges the same values between two
separately provisioned runners through PostgreSQL and a versioned S3 bucket.
"""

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

        head = pd.DataFrame(
            {
                "count": pd.array([2**53 + 1, None, -9], dtype="Int64"),
                "when": pd.to_datetime(
                    ["2025-01-15 12:00:00.000000123", None,
                     "2025-07-15 12:30:00.000000789"], utc=True
                ).tz_convert("America/New_York").as_unit("ns"),
            },
            index=pd.Index([30, 10, 20], dtype="int64", name="sample"),
        )
        # A bulk tail keeps the encoded frame above the 512 KiB control frame.
        tail = pd.DataFrame(
            {
                "count": pd.array(range(ROWS), dtype="Int64"),
                "when": pd.date_range("2026-01-01", periods=ROWS, freq="1001ms", tz="UTC")
                .tz_convert("America/New_York").as_unit("ns"),
            },
            index=pd.Index(range(1000, 1000 + ROWS), dtype="int64", name="sample"),
        )
        return pd.concat([head, tail])
        """,
        """
        import pandas as pd

        assert type(value) is pd.DataFrame and len(value) == 3 + ROWS
        assert list(value.columns) == ["count", "when"]
        pd.testing.assert_index_equal(
            value.index,
            pd.Index([30, 10, 20, *range(1000, 1000 + ROWS)], dtype="int64", name="sample"),
            exact=True,
        )
        assert value["count"].dtype == pd.Int64Dtype()
        assert value["when"].dtype == pd.DatetimeTZDtype(unit="ns", tz="America/New_York")
        head = value.iloc[:3]
        assert head["count"].isna().tolist() == [False, True, False]
        assert head["count"].dropna().tolist() == [9007199254740993, -9]
        when = head["when"]
        assert when.isna().tolist() == [False, True, False]
        present = when.dropna().dt
        assert present.nanosecond.tolist() == [123, 789]
        assert present.strftime("%Y-%m-%dT%H:%M:%S%z").tolist() == [
            "2025-01-15T07:00:00-0500", "2025-07-15T08:30:00-0400",
        ]
        tail = value.iloc[3:]
        assert tail["count"].tolist() == list(range(ROWS))
        pd.testing.assert_series_equal(
            tail["when"].reset_index(drop=True),
            pd.Series(pd.date_range("2026-01-01", periods=ROWS, freq="1001ms", tz="UTC")
                      .tz_convert("America/New_York").as_unit("ns"), name="when"),
        )
        """,
    ),
    "polars": (
        """
        import polars as pl

        head = pl.DataFrame({
            "count": pl.Series([2**53 + 1, None, -9], dtype=pl.Int64),
            "label": pl.Series(["winter", "", None], dtype=pl.String),
            "when": pl.Series([
                "2025-01-15T12:00:00.000000123Z", "2025-07-15T12:30:00.000000789Z", None,
            ]).str.to_datetime(time_unit="ns").dt.convert_time_zone("America/New_York"),
        })
        # A bulk tail keeps the encoded frame above the 512 KiB control frame.
        tail = pl.DataFrame({
            "count": pl.Series(range(ROWS), dtype=pl.Int64),
            "label": pl.Series([f"row-{i}" for i in range(ROWS)], dtype=pl.String),
            "when": pl.Series([1767225600000000000 + i * 1000000123 for i in range(ROWS)],
                              dtype=pl.Int64).cast(pl.Datetime("ns", "UTC"))
            .dt.convert_time_zone("America/New_York"),
        })
        return pl.concat([head, tail])
        """,
        """
        import polars as pl

        assert type(value) is pl.DataFrame and value.height == 3 + ROWS
        assert list(value.schema.items()) == [
            ("count", pl.Int64), ("label", pl.String),
            ("when", pl.Datetime("ns", "America/New_York")),
        ]
        head = value.head(3)
        assert head["count"].to_list() == [9007199254740993, None, -9]
        assert head["label"].to_list() == ["winter", "", None]
        when = head["when"]
        # Python datetime has only microsecond precision; compare the stored ns ticks.
        assert when.cast(pl.Int64).to_list() == [
            1736942400000000123, 1752582600000000789, None,
        ]
        assert when.dt.strftime("%Y-%m-%dT%H:%M:%S%z").to_list() == [
            "2025-01-15T07:00:00-0500", "2025-07-15T08:30:00-0400", None,
        ]
        tail = value.slice(3)
        assert tail["count"].to_list() == list(range(ROWS))
        assert tail["label"].to_list() == [f"row-{i}" for i in range(ROWS)]
        assert tail["when"].cast(pl.Int64).to_list() == [
            1767225600000000000 + i * 1000000123 for i in range(ROWS)
        ]
        """,
    ),
}

# Bulk rows appended to the pandas/Polars fidelity frames.
ROWS = 60000
CONTROL_FRAME = 512 * 1024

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


def dag_source(name):
    produce, consume = (
        # Module scope admits only imports and functions: inline the row count.
        indent(dedent(body).strip("\n"), "    ").replace("ROWS", str(ROWS))
        for body in CASES[name]
    )
    return DAG.format(produce=produce, consume=consume)


YAML_MANIFEST = """\
schema_version: 1
dag_id: ordinary_scientific
producers:
  producer:
    callable: tasks.producer
    output_codec: "pickle"
  consumer:
    callable: tasks.consumer
    inputs: {value: {task: producer, output: result}}
"""


def yaml_authoring(root, flow, env, source, name):
    """Lower the decorated graph to YAML and require an identical plan."""
    decorated = root / "decorated.py"
    source.rename(decorated)
    source.write_text("".join(
        line for line in decorated.read_text(encoding="utf-8").splitlines(keepends=True)
        if not line.startswith(("@task(", "from flow_sdk.local import task"))
    ), encoding="utf-8")
    manifest = root / "dag.yaml"
    manifest.write_text(YAML_MANIFEST, encoding="utf-8")
    authoring = [source, "--yaml", manifest]
    python_plan = json.loads(command(f"{name} Python plan", [flow, "plan", decorated], root, env))
    yaml_plan = json.loads(command(f"{name} YAML plan", [flow, "plan", *authoring, "--json"],
                                   root, env))
    require(yaml_plan == python_plan, f"{name}: YAML and Python plan contracts differ")
    require(any(task.get("output_codec") == {"id": "pickle", "version": 1,
                                             "max_bytes": 16 * 1024 * 1024}
                for task in _plan_tasks(yaml_plan)),
            f"{name}: YAML plan does not declare the trusted pickle contract: {yaml_plan}")
    decorated.unlink()
    check_effects(root, {})
    require(not list(root.glob("run.sqlite*")), "planning created SQLite state")
    return authoring


def _plan_tasks(plan):
    tasks = plan.get("tasks", ())
    return tasks.values() if isinstance(tasks, dict) else tasks


def check_journey(root, flow, name, env, *, placed=False, yaml=False):
    root.mkdir()
    source = root / "dag.py"
    source.write_text(dag_source(name), encoding="utf-8")
    authoring = yaml_authoring(root, flow, env, source, name) if yaml else [source]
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
        ["run", *authoring, *storage, *run_options],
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
    # No scientific payload fits even in the 512 KiB worker request frame.
    require(len(data) > CONTROL_FRAME,
            f"{name} payload ({len(data)} bytes) did not exceed the control frame")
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
    finished = invoke("exact resume", ["resume", *authoring, *storage, *resume_options],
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
    print(f"PASS {name}: exact SQLite resume preserved the scientific object "
          f"({len(data)} encoded bytes{', YAML' if yaml else ''})")


def provision_venv(wheel, wheelhouse, name, venv):
    """Create ``venv`` offline: the wheel alone, then the case's hash-locked stock wheels."""
    abi = f"cp{sys.version_info.major}{sys.version_info.minor}"
    lock = "polars" if name == "polars" else f"{abi}_{name}"
    requirements = Path(__file__).resolve().with_name(
        f"ordinary_scientific_{lock}_requirements.txt")
    require(requirements.is_file(), f"no scientific lock for {lock}")
    require(not Path(venv).resolve().is_relative_to(ROOT), "set TMPDIR outside the checkout")
    subprocess.run([sys.executable, "-I", "-B", "-m", "venv", venv], check=True)
    python = Path(venv) / "bin" / "python"
    env = {**os.environ, "PIP_CONFIG_FILE": os.devnull}
    pip = [python, "-I", "-B", "-m", "pip", "--isolated", "--disable-pip-version-check"]
    offline = ["install", "--quiet", "--no-index", "--no-cache-dir", "--only-binary=:all:"]
    subprocess.run([*pip, *offline, "--no-deps", wheel], check=True, env=env)
    subprocess.run([*pip, *offline, "--find-links", wheelhouse, "--require-hashes",
                    "-r", requirements], check=True, env=env)
    subprocess.run([*pip, "check"], check=True, env=env)
    print(f"Provisioned {name} ({lock}) offline from {wheelhouse} into {venv}", flush=True)
    return python, env


def provisioned(wheel, wheelhouse, cases, placed, yaml=False):
    """Run each case in its own fresh venv provisioned offline from the hash locks.

    Follows the documented lane procedure: the wheel alone without dependencies,
    then the case's stock wheels from ``wheelhouse`` with ``--require-hashes``.
    """
    for name in cases:
        with tempfile.TemporaryDirectory(prefix="rf-scientific-venv-") as temp:
            python, env = provision_venv(wheel, wheelhouse, name, Path(temp).resolve() / "venv")
            code = subprocess.run(
                [python, "-E", "-s", "-B", Path(__file__).resolve(), "--case", name,
                 *(["--placed"] if placed else []), *(["--yaml"] if yaml else [])],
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
    parser.add_argument("--yaml", action="store_true",
                        help="declare the graph in YAML (after asserting plan equality)")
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
        return provisioned(wheel, wheelhouse, cases, args.placed, args.yaml)
    if sys.prefix == sys.base_prefix:
        parser.error("run with the Python interpreter from a fresh installed venv")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-scientific-objects-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            flow, env = environment(root, cases)
            for name in cases:
                check_journey(root / name, flow, name, env, placed=args.placed, yaml=args.yaml)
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
    print(f"PASS installed ordinary scientific objects ({', '.join(cases)})"
          f"{' placed' if args.placed else ''}{' YAML' if args.yaml else ''}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
