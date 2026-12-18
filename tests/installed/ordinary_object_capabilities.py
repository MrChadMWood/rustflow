"""Check derived object capabilities in installed ordinary placement (P35).

The runner derives decoder, project and artifact-access requirements from the
exact object graph. A slot whose profile withholds one of them gets an
explained denial without an attempt, still runs its compatible work, and a
compatible peer takes the denied task's first attempt. SQLite covers trusted
pickle and a pinned custom codec project; PostgreSQL 16 covers built-in JSON,
trusted pickle and the same pinned custom codec project.
"""

import argparse
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import sysconfig
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import ROOT, command, require
from ordinary_objects import (
    CUSTOM, CUSTOM_CONSUME, CUSTOM_PRODUCE, JSON_CONSUME, JSON_PRODUCE, PAYLOAD, PICKLE_CONSUME,
    PICKLE_PRODUCE, PIP, PROJECT, Case, check_consumer, check_nonresult, check_object, fixture_wheel, install,
    placed_native_facts, require_fresh_placement, require_placed_refusal,
)

ACCESS = "artifact:managed"
DECODERS = {"json": "decoder:json-v1", "pickle": "decoder:pickle-v1"}
CUSTOM_DECODER = f"decoder:custom.{CUSTOM['module']}-v{CUSTOM['version']}"


def missing(*labels):
    return [{"code": "missing_capability", "capability": label} for label in sorted(labels)]


class Placed:
    def __init__(self, case, postgres):
        self.case, self.postgres = case, postgres
        self.target = ["--postgres"] if postgres is not None else ["--db", case.db]
        self.policy = case.cwd / "placement.json"
        args = [case.source, *self.target, "--artifact-root", case.cas, "--placement", self.policy]
        self.run_args = [case.flow, "run", *args]
        self.resume_args = [case.flow, "resume", *args]

    def place(self, policy):
        self.policy.write_text(json.dumps(policy), encoding="utf-8")

    def facts(self):
        return placed_native_facts(self.case, self.postgres)

    def epochs(self):
        if self.postgres is not None:
            rows = self.postgres.sql(
                self.case.cwd.name, "SELECT task, epoch FROM flow_native_v1.invocation ORDER BY task"
            ).splitlines()
            return [(task, int(epoch)) for task, epoch in (row.split("|") for row in rows)]
        with closing(sqlite3.connect(self.case.db.as_uri() + "?mode=ro", uri=True)) as conn:
            return conn.execute("SELECT task, epoch FROM invocation ORDER BY task").fetchall()

    def discover(self, task):
        return self.case.invoke(
            f"discover {task}", [self.case.flow, "discover-placement", task, *self.target]
        )

    def explain(self, discovery, task, slot):
        """Source-free claim explanation for the current incarnation of ``slot``."""
        [worker] = [
            worker["worker_incarnation"] for worker in discovery["current_workers"]
            if worker["worker_slot"] == slot
        ]
        invocation = discovery["invocation"]
        report = self.case.invoke(
            f"inspect {task} placement for {slot}",
            [self.case.flow, "inspect-placement", invocation["run"], invocation["revision"],
             task, worker, *self.target],
        )
        require(report["worker_slot"] == slot and report["invocation"]["task"] == task,
                f"inspection selected the wrong pair: {report}")
        return report["policy"]


def denied(reasons):
    return {"status": "denied", "code": "incompatible", "reasons": reasons}


def check_decoder_and_access(case, codec, postgres=None):
    """A slot without the consumer's decoder runs only the producer."""
    placed = Placed(case, postgres)
    decoder = DECODERS[codec]

    # Derived facts cannot be self-declared or invented by a profile.
    for label, policy in (
        ("declared derived capability", {"profiles": {"local": {"capabilities": [decoder]}}}),
        ("declared derived requirement",
         {"requires": {"producer": [ACCESS]}, "profiles": {"local": {}}}),
        ("access outside the graph",
         {"profiles": {"local": {"object_access": ["decoder:other-v1"]}}}),
    ):
        placed.place(policy)
        require_placed_refusal(case, label, placed.run_args, b"invalid ordinary placement")
        require_fresh_placement(case, postgres)
    placed.place({"profiles": {"limited": {"object_access": [ACCESS]}}})
    require_placed_refusal(case, "no decoding slot", placed.run_args, b"impossible configuration")
    require_fresh_placement(case, postgres)

    placed.place({
        "retain_offline": True,
        "profiles": {"limited": {"object_access": [ACCESS]}, "reader": {"online": False}},
    })
    first = case.invoke("limited slot runs only the producer", placed.run_args, code=1)
    require(first["placement_revision"] == 1, "wrong initial placement revision")
    check_nonresult(first["tasks"]["consumer"], "pending")
    blob = check_object(first["tasks"]["producer"], codec, case.cas)
    exact = blob.read_bytes()
    before = placed.facts()
    require([(task, epoch, revision, slot) for task, _, epoch, revision, slot, _ in before[2]]
            == [("producer", 1, 1, "limited")], f"denied slot consumed an attempt: {before[2]}")
    require(placed.epochs() == [("consumer", 0), ("producer", 1)], "consumer left epoch zero")
    discovery = placed.discover("consumer")
    require(
        discovery["attempts"] == [] and discovery["compatible_registered_workers"] == []
        and discovery["offline_profiles"]
        == [{"worker_slot": "reader", "compatible": True, "reasons": []}],
        f"consumer discovery did not separate denial from offline capacity: {discovery}",
    )
    for _ in range(2):
        require(placed.explain(discovery, "consumer", "limited") == denied(missing(decoder)),
                "limited slot did not explain its missing decoder")
        require(placed.explain(placed.discover("producer"), "producer", "limited")
                == {"status": "compatible"}, "limited slot lost its compatible producer")
    require(placed.facts() == before and placed.epochs() == [("consumer", 0), ("producer", 1)],
            "explanation changed native admission state")
    case.bodies(consumed=False)

    # A compatible peer takes the denied consumer's first attempt. The other
    # slot now withholds artifact access as well.
    placed.place({
        "expected_revision": 1,
        "profiles": {"limited": {"object_access": []}, "reader": {}},
    })
    case.input.write_text("different if recomputed", encoding="utf-8")
    finished = case.invoke("compatible peer consumes", placed.resume_args)
    require(finished["placement_revision"] == 2, "wrong replacement revision")
    require(finished["tasks"]["producer"] == first["tasks"]["producer"]
            and blob.read_bytes() == exact, "replacement changed the accepted object")
    check_consumer(finished["tasks"]["consumer"])
    _, _, claims, receipts = placed.facts()
    consumer, producer = claims
    require(producer == before[2][0] and consumer[0] == "consumer"
            and consumer[2:5] == (1, 2, "reader"),
            f"consumer used an unexpected fence or worker: {claims}")
    require(len(receipts) == 2, "expected exactly two receipts")
    case.bodies(consumed=True)
    after = placed.discover("consumer")
    require(placed.explain(after, "consumer", "limited") == denied(missing(ACCESS, decoder))
            and placed.explain(after, "producer", "limited") == denied(missing(ACCESS))
            and placed.explain(after, "consumer", "reader") == {"status": "compatible"},
            "current policy did not explain withheld artifact access")
    return finished


def check_project(case, origin, postgres=None):
    """A slot without the custom codec's pinned project runs nothing of it."""
    placed = Placed(case, postgres)
    project = f"project:{origin}"
    placed.place({"profiles": {
        "full": {},
        "unpinned": {"object_access": [ACCESS, CUSTOM_DECODER]},
    }})
    report = case.invoke("compatible peer runs the custom codec graph", placed.run_args)
    check_object(report["tasks"]["producer"], CUSTOM, case.cas)
    check_consumer(report["tasks"]["consumer"])
    _, workers, claims, _ = placed.facts()
    require(
        [(task, epoch, revision, slot) for task, _, epoch, revision, slot, _ in claims]
        == [("consumer", 1, 1, "full"), ("producer", 1, 1, "full")],
        f"slot without the project claimed work: {claims}",
    )
    require(sorted(slot for _, slot in workers) == ["full", "unpinned"],
            "both slots should have registered")
    case.bodies(consumed=True)
    discovery = placed.discover("consumer")
    require(
        placed.explain(discovery, "consumer", "unpinned") == denied(missing(project))
        and placed.explain(placed.discover("producer"), "producer", "unpinned")
        == denied(missing(project))
        and placed.explain(discovery, "consumer", "full") == {"status": "compatible"},
        "project requirement was not derived from the codec origin",
    )
    return report


SDK_INSPECT = """\
import json
import sys
from flow_sdk.local import inspect
print(json.dumps(inspect(postgres=True) if sys.argv[1] == "--postgres" else inspect(sys.argv[1])))
"""


def check_passive_without_package(case, postgres, expected):
    """Source-free inspection never imports the codec/model package or decodes.

    The fixture package is removed from the venv and the DAG source and
    artifact root are withheld; CLI and SDK inspection return the exact
    retained report without changing native state or touching a probe.
    """
    placed = Placed(case, postgres)
    target = ["--postgres"] if postgres is not None else [str(case.db)]
    before, probes = placed.facts(), case.probes()
    purelib = Path(command("locate the fixture package", [
        case.python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))",
    ], case.cwd, case.env).strip())
    package = purelib / PROJECT
    offline = package.with_name(PROJECT + ".offline")
    hidden = [path for path in (case.source, case.cas, placed.policy) if path.exists()]
    command("fixture package importable before removal",
            [case.python, "-I", "-c", f"import {PROJECT}"], case.cwd.parent, case.env)
    package.rename(offline)
    for path in hidden:
        path.rename(path.with_name(path.name + ".offline"))
    try:
        command("fixture package not importable after removal",
                [case.python, "-I", "-c", f"import {PROJECT}"], case.cwd.parent, case.env, code=1)
        for label, argv in (
            ("CLI inspect without package, source or CAS", [case.flow, "inspect", *placed.target]),
            ("SDK inspect without package, source or CAS",
             [case.python, "-I", "-c", SDK_INSPECT, *target]),
        ):
            require(case.invoke(label, argv) == expected, f"{label} changed the report")
    finally:
        for path in hidden:
            path.with_name(path.name + ".offline").rename(path)
        offline.rename(package)
    require(placed.facts() == before, "passive inspection changed native state")
    require(case.probes() == probes, "passive inspection imported the package or decoded")


def codec_origin(python, cwd, env):
    script = (
        "import json; from flow_sdk.local import _placed_codec_origins; "
        f"print(json.dumps(_placed_codec_origins([{CUSTOM['module']!r}])))"
    )
    [[module, origin]] = json.loads(command("pin custom codec origin", [python, "-I", "-c", script],
                                            cwd, env))
    require(module == CUSTOM["module"] and re.fullmatch(r"sha256:[0-9a-f]{64}", origin),
            "unexpected codec origin")
    return origin


def run_sqlite(wheel):
    with tempfile.TemporaryDirectory(prefix="rf-objcap-") as temp:
        root = Path(temp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, python = install(root, wheel, env)
        check_decoder_and_access(
            Case(root / "pickle", flow, python, env, "pickle", PICKLE_PRODUCE, PICKLE_CONSUME),
            "pickle",
        )
        check_project(
            Case(root / "custom", flow, python, env, CUSTOM, CUSTOM_PRODUCE, CUSTOM_CONSUME),
            codec_origin(python, root, env),
        )
    return "SQLite pickle decoder, artifact access and custom codec project"


def run_postgres(wheel, image):
    from postgres_preview import Journey
    from preview_matrix import POSTGRES_MAJOR, expected_postgres_major

    docker = shutil.which("docker")
    require(docker is not None, "local Docker with a cached PostgreSQL image is required")
    major = expected_postgres_major()
    require(major >= POSTGRES_MAJOR, f"expected PostgreSQL {POSTGRES_MAJOR} or newer")
    with tempfile.TemporaryDirectory(prefix="rf-objcap-pg-") as temp:
        root = Path(temp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        require(len(os.fsencode(root / "probe/.s.PGSQL.5432")) < 108,
                "set TMPDIR to a shorter path for Unix sockets")
        journey = Journey(root, Path(docker).resolve())
        journey.install(wheel)
        python = journey.flow.with_name("python")
        image_id = journey.command(
            "require cached PostgreSQL image",
            [*journey.docker, "image", "inspect", "--format", "{{.Id}}", "--", image],
            timeout=30,
        ).strip()
        require(re.fullmatch(r"sha256:[0-9a-f]{64}", image_id), "expected one cached image ID")
        fixture = fixture_wheel(root)
        journey.command("offline fixture install",
                        [python, *PIP, "install", "--no-index", fixture])
        fixture.unlink()
        with journey.server(image_id, expected_major=major) as version:
            journey.sql("postgres", "CREATE DATABASE json_capabilities")
            check_decoder_and_access(Case(
                root / "json_capabilities", journey.flow, python,
                journey.flow_env("json_capabilities"), "json", JSON_PRODUCE, JSON_CONSUME, PAYLOAD,
            ), "json", postgres=journey)
            journey.sql("postgres", "CREATE DATABASE pickle_capabilities")
            pickled = Case(
                root / "pickle_capabilities", journey.flow, python,
                journey.flow_env("pickle_capabilities"), "pickle", PICKLE_PRODUCE, PICKLE_CONSUME,
            )
            finished = check_decoder_and_access(pickled, "pickle", postgres=journey)
            check_passive_without_package(pickled, journey, finished)
            journey.sql("postgres", "CREATE DATABASE custom_capabilities")
            env = journey.flow_env("custom_capabilities")
            custom = Case(
                root / "custom_capabilities", journey.flow, python, env, CUSTOM, CUSTOM_PRODUCE,
                CUSTOM_CONSUME,
            )
            report = check_project(custom, codec_origin(python, root, env), postgres=journey)
            check_passive_without_package(custom, journey, report)
    return ("PostgreSQL JSON and pickle decoders, artifact access, custom codec project and "
            f"passive inspection without the codec package (server_version_num={version})")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use a private disposable PostgreSQL server instead of SQLite")
    parser.add_argument("--image", default="postgres:16.4", help="cached PostgreSQL Docker image")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if (sys.platform != "linux" or sys.implementation.name != "cpython"
            or sysconfig.get_config_var("Py_GIL_DISABLED")):
        parser.error("use a GIL-enabled Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        scope = run_postgres(wheel, args.image) if args.postgres else run_sqlite(wheel)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed object capabilities: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed object capabilities, {scope}: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
