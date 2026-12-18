"""Exchange installed objects between separately provisioned SQLite workers.

Each runner host has its own virtual environment (the wheel and the codec
fixture installed separately), interpreter and working directory. Hosts share
only the project source, the SQLite database and the owner-private managed
artifact root. Runner A's slot produces built-in JSON, trusted pickle and
pinned custom codec objects while it is explained and excluded from the
consumer (it withholds the pickle decoder); A's working directory is removed
and its whole host directory made unreadable, and runner B consumes through an
exact placement replacement whose slot uses B's own interpreter.

An authored interpreter pin is explained as ``interpreter_mismatch`` and
excluded before dispatch while the producers proceed. ``--package-mismatch``
adds a third host whose codec package is a different version: the expected
behaviour is a ``missing_capability project:<origin>`` explanation and
exclusion before dispatch while compatible work proceeds elsewhere.

``--isolated-hosts-s3`` instead runs the PostgreSQL/S3 combination on
emulated independent hosts (``isolated_hosts.py``): each worker host has its
own network, mount, PID, UTS and IPC namespaces and private filesystem, and
reaches only the declared PostgreSQL and S3 endpoints. Host A produces into
the versioned bucket and is then lost (SIGKILL of every process on the host);
host B, which can never see A's files, consumes after an exact placement
replacement.

Each lane prints one ``MATRIX`` JSON line recording the actual versions,
backend, storage and isolation of the combination it exercised.
"""

import argparse
import base64
import secrets
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import sysconfig
import tempfile
from contextlib import closing
from pathlib import Path
from zipfile import ZipFile

from local_preview import ROOT, command, require
from ordinary_object_capabilities import codec_origin
from ordinary_objects import (
    CODEC, CUSTOM, CUSTOM_CONSUME, CUSTOM_PRODUCE, JSON_CONSUME, JSON_PRODUCE, MODEL, PAYLOAD,
    PICKLE_CONSUME, PICKLE_PRODUCE, PIP, PROJECT, check_object,
)
from ordinary_rerun import check_effects

ACCESS = "artifact:managed"
CUSTOM_DECODER = f"decoder:custom.{CUSTOM['module']}-v{CUSTOM['version']}"

DAG = f"""\
from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task(output_codec="json")
def make_json():
    record("make_json")
    payload = Path("input.txt").read_text(encoding="utf-8")
{JSON_PRODUCE}


@task(output_codec="pickle")
def make_pickle():
    record("make_pickle")
    payload = "original"
{PICKLE_PRODUCE}


@task(output_codec={CUSTOM!r})
def make_custom():
    record("make_custom")
    payload = "original"
{CUSTOM_PRODUCE}


@task(inputs={{"value": "make_json", "pickled": "make_pickle", "custom": "make_custom"}})
def consume(value, pickled, custom):
    record("consume")
{JSON_CONSUME}
    value = pickled
{PICKLE_CONSUME}
    value = custom
{CUSTOM_CONSUME}
    return 42
"""

VERSIONS = f"""\
import json, platform, sqlite3, sys
from importlib.metadata import version
print(json.dumps({{
    "python": platform.python_version(),
    "implementation": sys.implementation.name,
    "executable": sys.executable,
    "rustflow-local-preview": version("rustflow-local-preview"),
    {PROJECT!r}: version({PROJECT!r}),
    "sqlite": sqlite3.sqlite_version,
}}))
"""


def fixture_wheel(directory, version="1.0", *, model_source=MODEL, codec_source=CODEC):
    """The ordinary_objects codec fixture at an explicit package version."""
    directory.mkdir(parents=True, exist_ok=True)
    wheel = directory / f"{PROJECT}-{version}-py3-none-any.whl"
    dist = f"{PROJECT}-{version}.dist-info"
    files = {
        f"{PROJECT}/__init__.py": "",
        f"{PROJECT}/model.py": model_source,
        f"{PROJECT}/codec.py": codec_source,
        f"{dist}/METADATA": f"Metadata-Version: 2.1\nName: {PROJECT}\nVersion: {version}\n",
        f"{dist}/WHEEL": "Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    }
    record = f"{dist}/RECORD"
    with ZipFile(wheel, "w") as archive:
        entries = []
        for name, text in files.items():
            data = text.encode("utf-8")
            archive.writestr(name, data)
            digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=")
            entries.append(f"{name},sha256={digest.decode('ascii')},{len(data)}\n")
        archive.writestr(record, "".join(entries) + f"{record},,\n")
    return wheel


class Host:
    """One separately provisioned runner host: venv, interpreter and cwd."""

    def __init__(self, root, name, wheel, fixture, interpreter=sys.executable):
        self.name = name
        self.root = root / name
        self.cwd = self.root / "work"
        self.cwd.mkdir(parents=True)
        self.env = {"PATH": os.defpath, "HOME": str(self.root), "TMPDIR": str(self.root),
                    "LANG": "C.UTF-8"}
        venv = self.root / "venv"
        command(f"{name}: fresh venv", [interpreter, "-I", "-m", "venv", venv], self.root,
                self.env)
        bin_dir = venv / "bin"
        self.env["PATH"] = os.pathsep.join((str(bin_dir), os.defpath))
        self.python, self.flow = bin_dir / "python", bin_dir / "flow"
        for package in (wheel, fixture):
            command(f"{name}: offline install", [self.python, *PIP, "install", "--no-index",
                                                 package], self.root, self.env)
        self.origin = codec_origin(self.python, self.root, self.env)
        self.versions = json.loads(command(f"{name}: versions", [self.python, "-I", "-c",
                                                                 VERSIONS], self.root, self.env))

    def workdir(self, lane):
        path = self.cwd / lane
        if not path.exists():
            path.mkdir()
            (path / "input.txt").write_text(PAYLOAD, encoding="utf-8")
        return path

    def invoke(self, label, argv, lane, *, code=0, error=None):
        out = command(f"{self.name}: {label}", [self.flow, *argv], self.workdir(lane), self.env,
                      code=code, error=error)
        return json.loads(out) if out else None


class Shared:
    """What separately provisioned hosts share: source, SQLite and artifact root."""

    def __init__(self, root, lane):
        self.lane = lane
        self.dir = root / "shared" / lane
        self.dir.mkdir(parents=True)
        self.source = self.dir / "dag.py"
        self.source.write_text(DAG, encoding="utf-8")
        self.db = self.dir / "run.sqlite"
        self.cas = self.dir / "cas"
        self.cas.mkdir(mode=0o700)

    def args(self, action, policy):
        return [action, self.source, "--db", self.db, "--artifact-root", self.cas,
                "--placement", policy]

    def target(self):
        return ["--db", self.db]

    def query(self, sql):
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as conn:
            return conn.execute(sql).fetchall()

    def claims(self):
        return self.query(
            "SELECT a.task, a.epoch, a.placement_revision, w.logical_id FROM attempt a "
            "JOIN worker w ON w.incarnation = a.worker ORDER BY a.task, a.epoch")

    def epochs(self):
        return self.query("SELECT task, epoch FROM invocation ORDER BY task")

    def accepted(self):
        return [task for (task,) in self.query("SELECT task FROM accepted ORDER BY task")]

    def blobs(self):
        return {path: path.read_bytes() for path in self.cas.rglob("blob-*")}


def explain(host, shared, task, slot, lane):
    discovery = host.invoke(f"discover {task}", ["discover-placement", task, *shared.target()],
                            lane)
    [worker] = [w["worker_incarnation"] for w in discovery["current_workers"]
                if w["worker_slot"] == slot]
    invocation = discovery["invocation"]
    report = host.invoke(f"inspect {task} on {slot}", [
        "inspect-placement", invocation["run"], invocation["revision"], task, worker,
        *shared.target()], lane)
    require(report["worker_slot"] == slot and report["invocation"]["task"] == task,
            f"inspection selected the wrong pair: {report}")
    return discovery, report


def policy_file(host, shared, name, policy):
    path = shared.dir / f"{name}.json"
    path.write_text(json.dumps(policy), encoding="utf-8")
    return path


def check_produced(report, cas):
    tasks = report["tasks"]
    return {
        "make_json": check_object(tasks["make_json"], "json", cas),
        "make_pickle": check_object(tasks["make_pickle"], "pickle", cas),
        "make_custom": check_object(tasks["make_custom"], CUSTOM, cas),
    }


def matrix(lane, hosts, slots, **extra):
    record = {
        "lane": lane,
        "backend": "sqlite",
        "storage": "local managed artifact root (owner-private, shared on one host)",
        "isolation": ("one Linux host; separate runner processes, venvs, interpreters and "
                      "working directories; shared SQLite file and artifact root"),
        "hosts": {host.name: {**host.versions, "codec_origin": host.origin} for host in hosts},
        "slots": slots,
        **extra,
    }
    print("MATRIX " + json.dumps(record, sort_keys=True), flush=True)
    return record


def check_exchange(root, a, b):
    """A produces with its own interpreter; B, separately provisioned, consumes."""
    lane = "exchange"
    shared = Shared(root, lane)
    require(a.origin == b.origin, "separately installed custom codec projects differ")
    first_policy = policy_file(a, shared, "initial", {
        "retain_offline": True,
        "profiles": {
            "a": {"python": str(a.python),
                  "object_access": [ACCESS, "decoder:json-v1", CUSTOM_DECODER,
                                    f"project:{a.origin}"]},
            "b": {"online": False},
        },
    })
    first = a.invoke("producers on runner A", shared.args("run", first_policy), lane, code=1)
    require(first["tasks"]["consume"] == {"status": "pending"}, f"consumer ran on A: {first}")
    produced = check_produced(first, shared.cas)
    require(shared.accepted() == ["make_custom", "make_json", "make_pickle"],
            f"unexpected acceptance: {shared.accepted()}")
    require(shared.claims() == [("make_custom", 1, 1, "a"), ("make_json", 1, 1, "a"),
                                ("make_pickle", 1, 1, "a")],
            f"producers were not claimed by slot a only: {shared.claims()}")
    discovery, report = explain(a, shared, "consume", "a", lane)
    require(discovery["attempts"] == [] and discovery["offline_profiles"]
            == [{"worker_slot": "b", "compatible": True, "reasons": []}],
            f"consumer discovery did not separate denial from offline capacity: {discovery}")
    require(report["policy"] == {"status": "denied", "code": "incompatible", "reasons": [
        {"code": "missing_capability", "capability": "decoder:pickle-v1"}]},
        f"slot a did not explain its missing decoder: {report['policy']}")
    blobs = shared.blobs()
    require(len(blobs) == 3 and set(blobs) == set(produced.values()),
            "the shared root does not hold exactly the three accepted objects")
    check_effects(a.workdir(lane), {"make_json": 1, "make_pickle": 1, "make_custom": 1})

    # Nothing private to the producer host remains available: its working
    # directory is removed and the rest of its host directory is unreadable.
    shutil.rmtree(a.workdir(lane))
    replacement = policy_file(b, shared, "replacement", {
        "expected_revision": 1,
        "profiles": {"a": {"online": False}, "b": {"python": str(b.python)}},
    })
    a.root.chmod(0)
    try:
        finished = b.invoke("separately provisioned runner B consumes",
                            shared.args("resume", replacement), lane)
    finally:
        a.root.chmod(0o700)
    require(finished["tasks"]["consume"]["status"] == "succeeded"
            and finished["tasks"]["consume"]["value"] == 42, f"consumer failed: {finished}")
    for task in produced:
        require(finished["tasks"][task] == first["tasks"][task],
                "resume changed an accepted object reference")
    require(shared.blobs() == blobs, "consumer changed or added managed bytes")
    require(shared.claims() == [("consume", 1, 2, "b"), ("make_custom", 1, 1, "a"),
                                ("make_json", 1, 1, "a"), ("make_pickle", 1, 1, "a")],
            f"unexpected worker assignment: {shared.claims()}")
    check_effects(b.workdir(lane), {"consume": 1})
    require(not (a.cwd / lane).exists(), "a producer re-created the removed working directory")
    return matrix(lane, (a, b), {"a": "runner A venv (producers)",
                                 "b": "runner B venv (consumer, after replacement)"},
                  codecs=["json-v1", "pickle-v1", f"custom.{CUSTOM['module']}-v1"])


def check_interpreter(root, a, b, c313=None):
    """An authored interpreter pin excludes a mismatched slot before dispatch.

    With ``c313`` (a host provisioned from a CPython 3.13 interpreter and the
    cp313 wheel of the same cut), a replacement whose consumer slot uses that
    interpreter satisfies the retained pin and consumes the 3.14-produced
    objects.
    """
    lane = "interpreter"
    shared = Shared(root, lane)
    observed = a.versions["python"]
    major, minor = observed.split(".")[:2]
    other = f"{major}.{int(minor) - 1}"
    policy = policy_file(a, shared, "initial", {
        "retain_offline": True,
        "runtime": {"consume": {"python": other}},
        "profiles": {"a": {"python": str(a.python)}, "standby": {"online": False}},
    })
    first = a.invoke("pinned consumer on a mismatched interpreter",
                     shared.args("run", policy), lane, code=1)
    require(first["tasks"]["consume"] == {"status": "pending"}, f"mismatched slot ran: {first}")
    check_produced(first, shared.cas)
    require(shared.epochs() == [("consume", 0), ("make_custom", 1), ("make_json", 1),
                                ("make_pickle", 1)],
            f"mismatched slot acquired a consumer attempt: {shared.epochs()}")
    discovery, report = explain(a, shared, "consume", "a", lane)
    require(discovery["attempts"] == [] and discovery["offline_profiles"]
            == [{"worker_slot": "standby", "compatible": True, "reasons": []}],
            f"pinned consumer discovery was not explained: {discovery}")
    reason = {"code": "interpreter_mismatch", "required": other, "observed": observed}
    require(report["runtime"] == {"status": "mismatch", "required": {"python": other},
                                  "reasons": [reason]},
            f"slot a did not explain the interpreter mismatch: {report}")
    require(report["policy"] == {"status": "compatible"},
            f"interpreter exclusion was misreported as a policy denial: {report['policy']}")
    _, producer = explain(a, shared, "make_json", "a", lane)
    require(producer["runtime"] == {"status": "not_required"}
            and producer["policy"] == {"status": "compatible"},
            f"unpinned producer lost its compatible slot: {producer}")
    before = (shared.claims(), shared.epochs(), shared.accepted(), shared.blobs())
    # Separately provisioned B has the same interpreter version: a replacement
    # cannot satisfy the retained pin with it, and nothing is dispatched.
    replacement = policy_file(b, shared, "replacement", {
        "expected_revision": 1,
        "runtime": {"consume": {"python": other}},
        "profiles": {"a": {"online": False}, "b": {"python": str(b.python)},
                     "standby": {"online": False}},
    })
    again = b.invoke("replacement on the same interpreter version",
                     shared.args("resume", replacement), lane, code=2,
                     error="offline capacity: no online compatible profile for consume")
    require(again is None, "the refused replacement emitted a run report")
    after = (shared.claims(), shared.epochs(), shared.accepted(), shared.blobs())
    require(after == before, "an interpreter mismatch changed native admission state")
    check_effects(b.workdir(lane), {})
    if c313 is not None:
        finish_interpreter(shared, lane, a, b, c313, other, first)
    return matrix(lane, (a, b), {"a": f"observed {observed}, pin {other}",
                                 "b": f"observed {b.versions['python']}, pin {other}",
                                 "standby": "offline"},
                  result="consumer excluded before dispatch on every measured slot")


def finish_interpreter(shared, lane, a, b, c313, pin, first):
    """A matching interpreter on a separately provisioned host consumes."""
    observed = c313.versions["python"]
    require(observed.startswith(pin + "."), f"host c313 runs {observed}, not {pin}")
    blobs = shared.blobs()
    produced = {task: first["tasks"][task] for task in ("make_json", "make_pickle", "make_custom")}
    replacement = policy_file(c313, shared, "matching", {
        "expected_revision": 1,
        "runtime": {"consume": {"python": pin}},
        "profiles": {"a": {"online": False}, "b": {"online": False},
                     "c313": {"python": str(c313.python)}, "standby": {"online": False}},
    })
    shutil.rmtree(a.workdir(lane))
    finished = c313.invoke(f"replacement on CPython {observed} consumes",
                           shared.args("resume", replacement), lane)
    require(finished["tasks"]["consume"]["status"] == "succeeded"
            and finished["tasks"]["consume"]["value"] == 42,
            f"the matching interpreter did not consume: {finished}")
    for task, row in produced.items():
        require(finished["tasks"][task] == row, "resume changed an accepted object reference")
    require(shared.blobs() == blobs, "the consumer changed or added managed bytes")
    require(shared.claims() == [("consume", 1, 2, "c313"), ("make_custom", 1, 1, "a"),
                                ("make_json", 1, 1, "a"), ("make_pickle", 1, 1, "a")],
            f"unexpected worker assignment: {shared.claims()}")
    [(runtime,)] = shared.query(
        "SELECT w.runtime FROM attempt a JOIN worker w ON w.incarnation = a.worker "
        "WHERE a.task = 'consume'")
    require(json.loads(runtime)["python"] == observed,
            f"the consumer's worker did not retain the 3.13 runtime: {runtime}")
    check_effects(c313.workdir(lane), {"consume": 1})
    check_effects(b.workdir(lane), {})
    matrix("interpreter-combination", (a, b, c313), {
        "a": f"CPython {a.versions['python']} producers",
        "c313": f"CPython {observed} consumer, pin {pin}",
    }, result="objects produced on CPython "
              f"{a.versions['python']} decoded on CPython {observed}")


def check_package(root, a, c):
    """A slot whose codec package differs is excluded before dispatch."""
    lane = "package"
    shared = Shared(root, lane)
    require(a.origin != c.origin, "the different codec package version kept its origin")
    policy = policy_file(a, shared, "initial", {
        "prefer": {"make_custom": "c", "consume": "c"},
        "profiles": {"a": {"python": str(a.python)}, "c": {"python": str(c.python)}},
    })
    expected = [{"code": "missing_capability", "capability": f"project:{a.origin}"}]
    result = subprocess.run([a.flow, *shared.args("run", policy)], cwd=a.workdir(lane),
                            env=a.env, capture_output=True, timeout=180, check=False)
    observed = {"exit": result.returncode,
                "stderr": result.stderr.decode("utf-8", "replace")[-2000:],
                "claims": shared.claims() if shared.db.exists() else None}
    print(f"package mismatch observed: {json.dumps(observed)}", flush=True)
    require(result.returncode == 0, f"compatible work did not complete on slot a: {observed}")
    report = json.loads(result.stdout)
    check_produced(report, shared.cas)
    require(report["tasks"]["consume"]["value"] == 42, f"consumer failed: {report}")
    claims = shared.claims()
    require(all(slot == "a" for task, _, _, slot in claims if task in ("make_custom", "consume")),
            f"a slot with a different codec package claimed codec work: {claims}")
    for task in ("make_custom", "consume"):
        _, explained = explain(a, shared, task, "c", lane)
        require(explained["policy"] == {"status": "denied", "code": "incompatible",
                                        "reasons": expected},
                f"slot c did not explain its different codec package for {task}: {explained}")
    for task in ("make_json",):
        _, explained = explain(a, shared, task, "c", lane)
        require(explained["policy"] == {"status": "compatible"},
                f"slot c lost unrelated compatible work: {explained}")
    return matrix(lane, (a, c), {"a": f"{PROJECT} {a.versions[PROJECT]}",
                                 "c": f"{PROJECT} {c.versions[PROJECT]}"},
                  claims=claims)


ORIGIN_SCRIPT = (
    "import json; from flow_sdk.local import _placed_codec_origins; "
    f"print(json.dumps(_placed_codec_origins([{CUSTOM['module']!r}])))"
)


def isolated_s3(wheel, image, minio_image):
    """PostgreSQL and a versioned S3 bucket shared by emulated independent hosts."""
    from isolated_hosts import S3_ENDPOINT, S3_SOCKET, in_lab, lab, reexec_in_lab, s3_bridge

    if not in_lab():
        base = Path(tempfile.mkdtemp(prefix="rf-sepih-", dir=os.environ.get("TMPDIR", "/tmp")))
        port = s3_bridge(base / "s3")
        os.environ["RF_SEPARATE_WORKERS_S3"] = json.dumps([str(base), port])
        reexec_in_lab()  # does not return
    base, port = json.loads(os.environ["RF_SEPARATE_WORKERS_S3"])
    base = Path(base)
    from minio_fixture import Minio, store_config
    from ordinary_postgres_s3_objects import BUCKET, check_s3_object
    from postgres_preview import Journey as Postgres
    from preview_matrix import expected_postgres_major

    db = "separate_hosts"
    docker = Path(shutil.which("docker")).resolve()
    pg = Postgres(base / f"pg{secrets.token_hex(4)}", docker)
    pg.root.mkdir()
    fixture = fixture_wheel(base / "fixture")
    try:
        with pg.server(image, expected_major=expected_postgres_major()) as version, \
                Minio(base, docker, image=minio_image, host_port=port,
                      unix_socket=base / "s3" / S3_SOCKET) as minio, lab(base) as world:
            world.database_host(pg.socket)
            world.s3_host(base / "s3")
            minio.make_bucket(BUCKET)
            pg.sql("postgres", f"CREATE DATABASE {db}")
            hosts = {name: world.worker_host(name, index)
                     for index, name in enumerate(("node-a", "node-b"))}
            isolation = world.isolation_report()
            versions, origins = {}, {}
            for name, host in hosts.items():
                host.install(wheel)
                shutil.copyfile(fixture, host.dir / fixture.name)
                host.nsenter(["/run/host/venv/bin/python", *PIP, "install", "--no-index",
                              f"/run/host/{fixture.name}"], capture=True, timeout=300)
                (host.dir / fixture.name).unlink()
                for directory in ("work", "tmp"):
                    (host.dir / directory).mkdir()
                (host.dir / "work" / "dag.py").write_text(DAG, encoding="utf-8")
                store_config(host.dir / "object-store.json", S3_ENDPOINT, BUCKET, minio.user,
                             minio.password)
                env = {"PATH": os.defpath, "LANG": "C.UTF-8", "HOME": "/run/host"}
                versions[name] = json.loads(host.nsenter(
                    ["/run/host/venv/bin/python", "-I", "-c", VERSIONS], env=env,
                    capture=True).stdout)
                [[_, origins[name]]] = json.loads(host.nsenter(
                    ["/run/host/venv/bin/python", "-I", "-c", ORIGIN_SCRIPT], env=env,
                    capture=True).stdout)
            require(origins["node-a"] == origins["node-b"],
                    "separately installed custom codec projects differ")
            (hosts["node-a"].dir / "work" / "input.txt").write_text(PAYLOAD, encoding="utf-8")

            def flow(name, *argv, code=0):
                host = hosts[name]
                result = host.nsenter(["/run/host/venv/bin/flow", *argv], cwd="/run/host/work",
                                      env=host.flow_env(db, pg.secret), capture=True,
                                      check=False, timeout=300)
                require(result.returncode == code,
                        f"{name}: flow {argv[0]}: expected exit {code}, got "
                        f"{result.returncode}: {result.stderr[-2000:]}")
                require(minio.password not in result.stdout + result.stderr,
                        f"{name}: the store secret leaked into command output")
                return json.loads(result.stdout) if result.stdout else None

            store = ["--postgres", "--object-store", "/run/host/object-store.json"]
            (hosts["node-a"].dir / "initial.json").write_text(json.dumps({
                "retain_offline": True,
                "profiles": {
                    "a": {"python": "/run/host/venv/bin/python",
                          "object_access": [ACCESS, "decoder:json-v1", CUSTOM_DECODER,
                                            f"project:{origins['node-a']}"]},
                    "b": {"online": False},
                },
            }), encoding="utf-8")
            first = flow("node-a", "run", "dag.py", *store, "--placement", "/run/host/initial.json",
                         code=1)
            require(first["tasks"]["consume"] == {"status": "pending"},
                    f"consumer ran on node-a: {first}")
            objects = {
                task: check_s3_object(first["tasks"][task], codec, minio)
                for task, codec in (
                    ("make_json", {"id": "json", "version": 1, "max_bytes": 16 * 1024 * 1024}),
                    ("make_pickle", {"id": "pickle", "version": 1,
                                     "max_bytes": 16 * 1024 * 1024}),
                    ("make_custom", CUSTOM),
                )
            }
            require(sorted(minio.versions(BUCKET, "rustflow/"))
                    == sorted((key, version_id, True) for key, version_id in objects.values()),
                    "bucket holds versions other than the three accepted objects")
            discovery = flow("node-a", "discover-placement", "consume", "--postgres")
            [worker] = [w["worker_incarnation"] for w in discovery["current_workers"]
                        if w["worker_slot"] == "a"]
            invocation = discovery["invocation"]
            explained = flow("node-a", "inspect-placement", invocation["run"],
                             invocation["revision"], "consume", worker, "--postgres")["policy"]
            require(explained == {"status": "denied", "code": "incompatible", "reasons": [
                {"code": "missing_capability", "capability": "decoder:pickle-v1"}]},
                f"node-a did not explain its missing decoder: {explained}")
            for path in (hosts["node-a"].dir, hosts["node-b"].dir):
                require(not list(path.rglob("blob-*")), "managed object bytes were written locally")

            # The producer host is lost; the consumer host never sees its files.
            hosts["node-a"].kill()
            (hosts["node-b"].dir / "replacement.json").write_text(json.dumps({
                "expected_revision": 1,
                "profiles": {"a": {"online": False},
                             "b": {"python": "/run/host/venv/bin/python"}},
            }), encoding="utf-8")
            finished = flow("node-b", "resume", "dag.py", *store, "--placement",
                            "/run/host/replacement.json")
            require(finished["tasks"]["consume"]["status"] == "succeeded"
                    and finished["tasks"]["consume"]["value"] == 42,
                    f"consumer failed on node-b: {finished}")
            for task in objects:
                require(finished["tasks"][task] == first["tasks"][task],
                        "resume changed an accepted object")
            workers = pg.sql(db, """
                SELECT string_agg(a.task || '=' || w.logical_id, ',' ORDER BY a.task)
                FROM flow_native_v1.attempt a
                JOIN flow_native_v1.worker w ON w.incarnation = a.worker
            """).strip()
            require(workers == "consume=b,make_custom=a,make_json=a,make_pickle=a",
                    f"unexpected worker assignment: {workers}")
            check_effects(hosts["node-b"].dir / "work", {"consume": 1})
            check_effects(hosts["node-a"].dir / "work",
                          {"make_json": 1, "make_pickle": 1, "make_custom": 1})
            for host in hosts.values():
                for path in host.dir.rglob("*"):
                    if (path.is_file() and path.name != "object-store.json"
                            and "venv" not in path.parts):
                        require(minio.password.encode() not in path.read_bytes(),
                                f"store secret persisted outside the configuration: {path}")
            return {
                "lane": "isolated-hosts-postgres-s3",
                "backend": f"postgresql server_version_num={version}",
                "storage": f"versioned S3 bucket ({minio_image}) via the declared S3 host",
                "isolation": ("one Linux host emulating independent hosts: per-host network, "
                              "mount, PID, UTS and IPC namespaces, private filesystems, no "
                              "peer connectivity; shared only the declared PostgreSQL and S3 "
                              "endpoints; producer host lost (SIGKILL) before consumption"),
                "hosts": {name: {**versions[name], "codec_origin": origins[name],
                                 "hostname": isolation[name]["hostname"]}
                          for name in hosts},
                "slots": {"a": "node-a venv (producers)",
                          "b": "node-b venv (consumer, after replacement)"},
                "codecs": ["json-v1", "pickle-v1", f"custom.{CUSTOM['module']}-v1"],
            }
    finally:
        shutil.rmtree(base, ignore_errors=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--package-mismatch", action="store_true",
                        help="also exclude a host whose codec package is a different version")
    parser.add_argument("--isolated-hosts-s3", action="store_true",
                        help="run only the PostgreSQL/S3 lane on emulated independent hosts")
    parser.add_argument("--image", default="postgres:16.4", help="cached PostgreSQL image")
    parser.add_argument("--minio-image", default="minio/minio:RELEASE.2024-08-17T01-24-54Z")
    parser.add_argument("--py313-wheel", type=Path,
                        help="cp313 wheel of the same cut (with --py313)")
    parser.add_argument("--py313", type=Path,
                        help="CPython 3.13 interpreter for a host that satisfies the pin")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if (args.py313 is None) != (args.py313_wheel is None):
        parser.error("--py313-wheel and --py313 go together")
    if args.py313 is not None and not (
            args.py313_wheel.suffix == ".whl" and args.py313_wheel.is_file()
            and "-cp313-" in args.py313_wheel.name and args.py313.is_file()):
        parser.error("provide a cp313 .whl and an existing CPython 3.13 interpreter")
    if (sys.platform != "linux" or sys.implementation.name != "cpython"
            or sysconfig.get_config_var("Py_GIL_DISABLED")):
        parser.error("use a GIL-enabled Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    records = []
    if args.isolated_hosts_s3:
        try:
            record = isolated_s3(wheel, args.image, args.minio_image)
        except (AssertionError, KeyError, OSError, ValueError,
                subprocess.SubprocessError) as error:
            print(f"FAIL installed separate hosts over PostgreSQL and S3: {error}",
                  file=sys.stderr)
            return 1
        print("MATRIX " + json.dumps(record, sort_keys=True), flush=True)
        print(f"PASS installed separate hosts over PostgreSQL and S3: {wheel}")
        return 0
    try:
        with tempfile.TemporaryDirectory(prefix="rf-sepwork-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            original = fixture_wheel(root / "fixture-1")
            a = Host(root, "a", wheel, original)
            b = Host(root, "b", wheel, original)
            records.append(check_exchange(root, a, b))
            c313 = None
            if args.py313:
                c313 = Host(root, "c313", args.py313_wheel.resolve(), original,
                            interpreter=args.py313.resolve(strict=True))
            records.append(check_interpreter(root, a, b, c313))
            if args.package_mismatch:
                changed = fixture_wheel(root / "fixture-2", "2.0", model_source=MODEL.replace(
                    "self.x = x", "self.x = x  # 2.0"))
                c = Host(root, "c", wheel, changed)
                records.append(check_package(root, a, c))
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed separately provisioned SQLite workers: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed separately provisioned SQLite workers "
          f"({', '.join(record['lane'] for record in records)}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
