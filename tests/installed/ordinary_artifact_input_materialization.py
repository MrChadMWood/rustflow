"""Verify installed SQLite artifact-input materialization (optional GDB and PG16 cases)."""

import argparse
import hashlib
import json
import os
import platform
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

from local_preview import FIXTURES, ROOT, command, db_snapshot, require
from ordinary_materialization import receipts
from ordinary_materialization_dag import check_receipts
from ordinary_rerun import check_effects, install
from postgres_preview import Journey

ASSET = "ns:a"
PAYLOAD = bytes(range(256)) * 8
PENDING = {"version": 1, "task": "producer", "asset": ASSET, "status": "pending"}


def check_reference(cas, ref, data):
    workspace = ref["workspace_id"]
    digest = hashlib.sha256(data).hexdigest()
    require(
        re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace)
        and ref
        == {
            "format": "artifact-ref-v1",
            "backend": "local",
            "workspace_id": workspace,
            "blob_digest": f"sha256:{digest}",
            "byte_count": str(len(data)),
        },
        "report must expose only the bounded ordinary reference",
    )
    return cas / workspace / ("blob-" + digest)


def prerequisite(db):
    [(task, commit, ok, bundle, pending)] = [
        row for row in receipts(db) if row[0] == "z_prepare"
    ]
    require(ok == pending == 1, f"{task}: missing success receipt or outbox")
    require(
        bundle["status"] == "SUCCEEDED" and bundle["outputs"] == bundle["checks"] == [],
        "ordinary prerequisite published data or checks",
    )
    returned = bundle["returned"]
    require(
        returned == {"kind": "artifact", "artifact": returned["artifact"]},
        "invalid return",
    )
    return commit, returned["artifact"]


def graph(stdout, outcome):
    report = json.loads(stdout)
    require(
        type(report["version"]) is int
        and report
        == {
            "version": 1,
            "producer": report["producer"],
            "downstream": {"z_prepare": outcome},
        },
        "wrong DAG report or prerequisite evidence",
    )
    return report["producer"]


@contextmanager
def instrument_native(root, python, env, gdb):
    site = command(
        "locate private native binary",
        [python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
        root,
        env,
    ).strip()
    native = Path(site) / "flow_sdk/_bin/flow-local"
    require(
        native.is_relative_to(root / "venv"), "instrument only the test installation"
    )
    saved = native.with_name("flow-local.saved")
    native.rename(saved)
    try:
        debugger = shlex.join(
            [
                str(gdb),
                "-q",
                "-nx",
                "-batch",
                "--return-child-result",
                "-x",
                str(FIXTURES / "artifact_input_fault.gdb"),
                "--args",
                str(saved),
            ]
        )
        native.write_text(
            "#!/bin/sh\n"
            # Inspection must use the uninstrumented binary even in this case.
            'if [ "$1" != materialize ]; then\n'
            f'  exec {shlex.quote(str(saved))} "$@"\n'
            "fi\n"
            "cat > fault-request || exit 90\n"
            f'{debugger} "$@" > fault-gdb.log 2>&1\n'
            "code=$?\n"
            "[ ! -f fault-stdout ] || cat fault-stdout\n"
            'exit "$code"\n',
            encoding="utf-8",
        )
        native.chmod(0o700)
        yield
    finally:
        saved.replace(native)


def journey(root, flow, python, env, *, pg=None, gdb=None):
    operator = root / "operator"
    operator.mkdir()
    driver = operator / "sdk.py"
    shutil.copyfile(FIXTURES / "materialization_sdk.py", driver)
    sdk = [python, "-I", driver]
    text = (FIXTURES / "artifact_input_materialization.py").read_text(encoding="utf-8")

    def case(label, data, *, batch=False, postgres=False):
        cwd = root / label
        cwd.mkdir()
        source, db, cas = (cwd / name for name in ("dag.py", "run.sqlite", "cas"))
        variant = text
        if batch:
            variant = variant.replace('["ns:a"]', '["ns:a", "ns:b"]').replace(
                'return json.dumps([commit, digest]).encode("ascii")',
                'return {"ns:a": b"first", "ns:b": b"second"}',
            )
        if postgres:
            # Give the excluded route a normally publishable body, with no
            # SQLite receipt query that would independently prevent publication.
            start = text.index("    assert type(sample) is bytes")
            variant = text[:start] + '    return b"postgres-output"\n'
        source.write_text(variant, encoding="utf-8")
        (cwd / "seed").write_bytes(data)
        cas.mkdir(mode=0o700)
        return cwd, source, db, cas

    def materialize(route, source, db, cas):
        postgres = isinstance(db, str)
        if route == "sdk":
            return [*sdk, "materialize", source, "--postgres" if postgres else db, cas]
        backend = ["--postgres"] if postgres else ["--db", db]
        return [flow, "materialize", source, *backend, "--artifact-root", cas]

    def inspect_offline(cwd, source, db, cas, producer, effects):
        before = db_snapshot(db, ignore_empty_wal=True)
        imports = (cwd / "source-imports").read_bytes()
        require(imports, "the import probe missed execution")
        source.unlink()
        cas.rename(cwd / "offline-cas")
        for asset in (ASSET, "ns:missing"):
            for argv in (
                [flow, "inspect-materialization", asset, "--db", db],
                [*sdk, "inspect-materialization", asset, db],
            ):
                result = command(
                    "offline inspection",
                    argv,
                    operator,
                    env,
                    code=0 if asset == ASSET else 2,
                )
                if asset == ASSET:
                    require(
                        json.loads(result) == producer,
                        "offline inspection changed evidence",
                    )
                else:
                    require(
                        not result,
                        "inspection returned evidence for an undeclared asset",
                    )
        require(
            db_snapshot(db, ignore_empty_wal=True) == before,
            "inspection changed SQLite",
        )
        require(not cas.exists(), "inspection recreated the CAS")
        require(
            (cwd / "source-imports").read_bytes() == imports,
            "inspection imported the DAG",
        )
        check_effects(cwd, effects)

    for route in ("cli", "sdk"):
        for label, mode, data, code in (
            ("raise", "prerequisite-failure", PAYLOAD, 1),
            ("lose", "prerequisite-loss", PAYLOAD, 2),
            ("oversize", None, PAYLOAD + b"!", 1),
            ("batch", None, PAYLOAD, 1),
            ("empty", None, b"", 0),
            ("limit", None, PAYLOAD, 0),
        ):
            name = f"{route}-{label}"
            cwd, source, db, cas = case(name, data, batch=label == "batch")
            if mode:
                (cwd / mode).touch()
            stdout = command(
                name, materialize(route, source, db, cas), cwd, env, code=code
            )
            effects = {"z_prepare": 1}
            if code != 0:
                if code == 2:
                    require(
                        not stdout, "prerequisite loss returned an authoritative report"
                    )
                    check_receipts(db, {}, "z_prepare", None)
                else:
                    require(
                        graph(stdout, {"status": "failed"}) == PENDING,
                        "prerequisite failure exposed a publication",
                    )
                    check_receipts(db, {"z_prepare": "failed"}, None, None)
                producer = PENDING
                require(
                    not list(cas.glob("*/blob-*")),
                    "unsuccessful prerequisite installed a CAS object",
                )
                require(
                    not (cwd / "consumed").exists(), "producer consumed rejected input"
                )
            else:
                commit, input_ref = prerequisite(db)
                input_blob = check_reference(cas, input_ref, data)
                producer = graph(stdout, {"status": "succeeded", "artifact": input_ref})
                producer_commit, bundle = check_receipts(
                    db, {"z_prepare": "succeeded", "producer": "succeeded"}, None, None
                )
                record = producer["materialization"]
                require(
                    producer
                    == {**PENDING, "status": "succeeded", "materialization": record},
                    "wrong producer report",
                )
                require(
                    record.keys() == {"id", "commit", "artifact"}
                    and record["commit"] == producer_commit != commit,
                    "wrong publication receipt",
                )
                ref = record["artifact"]
                payload = json.dumps([commit, hashlib.sha256(data).hexdigest()]).encode(
                    "ascii"
                )
                output_blob = check_reference(cas, ref, payload)
                [output] = bundle["outputs"]
                material = (
                    f"{bundle['workspace']}\0{producer_commit}\0{output['coordinate']}"
                )
                identity = hashlib.sha256(
                    f"rustflow/native-materialization/v1\0{material}".encode()
                )
                require(
                    output["kind"] == "materialized"
                    and output["artifact"] == ref
                    and record["id"]
                    == "materialization:sha256:" + identity.hexdigest(),
                    "only the producer output may materialize",
                )
                require(
                    input_blob != output_blob
                    and set(cas.glob("*/blob-*")) == {input_blob, output_blob}
                    and input_blob.read_bytes()
                    == (cwd / "consumed").read_bytes()
                    == data
                    and output_blob.read_bytes() == payload,
                    "bytes differ between the committed prerequisite, producer binding and output evidence",
                )
                effects["producer"] = 1
            check_effects(cwd, effects)
            inspect_offline(cwd, source, db, cas, producer, effects)

        if pg:
            cwd, source, _, cas = case(f"{route}-pg", PAYLOAD, postgres=True)
            db = f"{route}_artifact_input"
            pg.sql("postgres", f"CREATE DATABASE {db}")
            stdout = pg.command(
                "excluded PostgreSQL artifact input",
                materialize(route, source, db, cas),
                cwd=cwd,
                env=pg.flow_env(db),
                code=1,
            )
            require(
                graph(stdout, {"status": "failed"}) == PENDING,
                "PostgreSQL exposed publication",
            )
            check_receipts(db, {"z_prepare": "failed"}, None, pg)
            check_effects(cwd, {"z_prepare": 1})
            require(
                not list(cas.glob("*/blob-*")),
                "excluded PostgreSQL input installed a CAS object",
            )

    if gdb:
        with instrument_native(root, python, env, gdb):
            for kind, route in (("missing", "cli"), ("corrupt", "sdk")):
                cwd, source, db, cas = case(kind, PAYLOAD)
                (cwd / "fault-kind").write_text(kind, encoding="ascii")
                # Inspect the fault marker even if GDB or native execution failed.
                result = subprocess.run(
                    materialize(route, source, db, cas),
                    cwd=cwd,
                    env=env,
                    capture_output=True,
                    timeout=120,
                    check=False,
                )
                if not (cwd / "fault-fired").exists():
                    log = cwd / "fault-gdb.log"
                    detail = (
                        log.read_text().strip()
                        if log.exists()
                        else "wrapper did not run"
                    )
                    raise AssertionError(
                        f"{kind}: did not interrupt a committed CAS open: {detail}"
                    )
                require(
                    result.returncode == 2 and not result.stdout,
                    f"{kind}: returned a publication report",
                )
                _, ref = prerequisite(db)
                require(
                    json.loads((cwd / "fault-fired").read_bytes()) == ref,
                    "fault did not target the exact committed reference",
                )
                blob = check_reference(cas, ref, PAYLOAD)
                expected = set() if kind == "missing" else {blob}
                require(
                    set(cas.glob("*/blob-*")) == expected,
                    "fault installed or recreated a blob",
                )
                if kind == "corrupt":
                    require(
                        blob.read_bytes() == b"\x01" + PAYLOAD[1:],
                        "fault changed corrupt data",
                    )
                require(
                    [row[0] for row in receipts(db)] == ["z_prepare"],
                    "fault created a producer receipt",
                )
                effects = {"z_prepare": 1}
                check_effects(cwd, effects)
                producer = json.loads(
                    command(
                        "inspect after input loss",
                        [flow, "inspect-materialization", ASSET, "--db", db],
                        operator,
                        env,
                    )
                )
                require(
                    producer == {**PENDING, "status": producer["status"]}
                    and producer["status"] in ("pending", "held", "in_flight"),
                    "fault published materialization evidence",
                )
                inspect_offline(cwd, source, db, cas, producer, effects)

    require(set(operator.iterdir()) == {driver}, "inspection wrote operator files")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--faults",
        action="store_true",
        help="inject missing/corrupt objects using GDB with Python on Linux x86_64",
    )
    parser.add_argument(
        "--postgres",
        action="store_true",
        help="also test the exclusion on socket-only PG16",
    )
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached image for --postgres"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    gdb = shutil.which("gdb") if args.faults else None
    if args.faults and (not gdb or platform.machine() != "x86_64"):
        parser.error("--faults requires Python-enabled GDB and Linux x86_64")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-art-input-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                docker = shutil.which("docker")
                require(docker, "Docker with a cached PG16 image is required")
                pg = Journey(root, Path(docker).resolve())
                require(
                    len(os.fsencode(pg.socket / ".s.PGSQL.5432")) < 108,
                    "set a shorter TMPDIR",
                )
                flow, python = install(root, wheel, pg.env)
                with pg.server(args.image):
                    journey(root, flow, python, pg.env, pg=pg, gdb=gdb)
            else:
                env = {
                    "PATH": os.defpath,
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "LANG": "C.UTF-8",
                }
                flow, python = install(root, wheel, env)
                journey(root, flow, python, env, gdb=gdb)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as exc:
        print(f"FAIL installed artifact-input materialization: {exc}", file=sys.stderr)
        return 1
    print(f"PASS installed artifact-input materialization: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
